"""Fetch comments that are missing from a month but that other comments replied to.

Since 2026-10-21 18:00 UTC every Reddit comment id is 13 characters long and not sequential, so
missing comments can't be found by walking the id range like build_day does for older ids. A
reply's parent_id still names a comment that existed. This reads every comment minute file of
the month, collects the 13 character parent ids that aren't in them, fetches those from Reddit
and writes them as minute files for build_day to read like any other input folder.

Comments that nobody replied to within the month can't be found this way.
"""

import io
import os
import re
import json
import shutil
from array import array
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import numpy as np
import zstandard
import discord_logging

import utils
from classes import is_sequential_id
from merge import ObjectType
from combine.merge_and_backfill import query_reddit, reg as minute_file_regex

log = discord_logging.get_logger()

# A 13 character comment id is a millisecond timestamp shifted left by 21 bits, counted from an
# epoch this many seconds before the unix epoch. created_utc matches it to within a second.
ID_TIMESTAMP_SHIFT = 21
ID_EPOCH_OFFSET_SECONDS = 1079538456

NAME_REGEX = re.compile(rb'"name":\s*"t1_([0-9a-z]+)"')
PARENT_REGEX = re.compile(rb'"parent_id":\s*"t1_([0-9a-z]+)"')
NEWLINE_ENCODED = "\n".encode('utf-8')


def id_created_utc(int_id):
	return (int_id >> ID_TIMESTAMP_SHIFT) / 1000 - ID_EPOCH_OFFSET_SECONDS


def id_day_index(int_id, month_start_utc):
	return int((id_created_utc(int_id) - month_start_utc) // 86400)


def read_lines_zst(path):
	with open(path, 'rb') as file_handle:
		reader = zstandard.ZstdDecompressor(max_window_size=2**31).stream_reader(file_handle, read_across_frames=True)
		for line in io.BufferedReader(reader, buffer_size=2**20):
			yield line


def collect_ids(month_start, month_end, input_folders):
	"""Read every comment minute file of the month and return, per day, the sorted 13 character
	ids that are present and the sorted 13 character parent ids that replies point at."""
	month_start_utc = month_start.replace(tzinfo=timezone.utc).timestamp()
	count_days = (month_end - month_start).days
	ids_by_day = [array('Q') for _ in range(count_days)]
	parents_by_day = [array('Q') for _ in range(count_days)]
	count_lines = 0
	day = month_start
	while day < month_end:
		for input_folder in input_folders:
			day_folder = os.path.join(input_folder, "comments", day.strftime('%y-%m-%d'))
			if not os.path.exists(day_folder):
				continue
			for file_name in sorted(os.listdir(day_folder)):
				if not minute_file_regex.search(file_name):
					continue
				for line in read_lines_zst(os.path.join(day_folder, file_name)):
					count_lines += 1
					match = NAME_REGEX.search(line)
					if match:
						str_id = match.group(1).decode()
					else:
						str_id = json.loads(line)['id']
					if not is_sequential_id(str_id):
						int_id = utils.base36decode(str_id)
						day_index = id_day_index(int_id, month_start_utc)
						if 0 <= day_index < count_days:
							ids_by_day[day_index].append(int_id)
					match = PARENT_REGEX.search(line)
					if match:
						parent_id = match.group(1).decode()
						if not is_sequential_id(parent_id):
							int_id = utils.base36decode(parent_id)
							day_index = id_day_index(int_id, month_start_utc)
							if 0 <= day_index < count_days:
								parents_by_day[day_index].append(int_id)
		log.info(f"comments: Collected reply parents through {day.strftime('%y-%m-%d')}, {count_lines:,} lines read")
		day += timedelta(days=1)

	return (
		[np.unique(np.frombuffer(ids, dtype=np.uint64)) for ids in ids_by_day],
		[np.unique(np.frombuffer(parents, dtype=np.uint64)) for parents in parents_by_day],
		count_lines,
	)


def find_missing_parents(ids_by_day, parents_by_day):
	missing = [np.setdiff1d(parents, ids, assume_unique=True) for ids, parents in zip(ids_by_day, parents_by_day)]
	return np.concatenate(missing) if missing else np.array([], dtype=np.uint64)


def minute_path(output_folder, minute):
	return os.path.join(output_folder, "comments", minute.strftime('%y-%m-%d'), f"RC_{minute.strftime('%y-%m-%d_%H-%M')}.zst")


def write_minute(output_folder, minute, objects):
	path = minute_path(output_folder, minute)
	if os.path.exists(path):
		objects = list(utils.read_obj_zst(path)) + objects
	os.makedirs(os.path.dirname(path), exist_ok=True)
	with zstandard.ZstdCompressor().stream_writer(open(path, 'wb')) as output_handle:
		for obj in objects:
			output_handle.write(json.dumps(obj, sort_keys=True).encode('utf-8'))
			output_handle.write(NEWLINE_ENCODED)


def fetch_and_write(missing_ids, month_start, month_end, output_folder, reddit):
	"""Fetch the missing ids, oldest first, and write each comment to the minute it was created in.
	The ids are in time order, so a minute is written once the ids being fetched are past it."""
	by_minute = defaultdict(list)
	count_fetched = 0
	chunks = list(utils.chunk_list([utils.base36encode(int(int_id)) for int_id in missing_ids], 100))
	for chunk_index, chunk in enumerate(chunks):
		for reddit_object in query_reddit(chunk, reddit, ObjectType.COMMENT):
			obj = reddit_object['data']
			created = datetime.utcfromtimestamp(obj['created_utc'])
			if month_start <= created < month_end:
				by_minute[created.replace(second=0, microsecond=0)].append(obj)
				count_fetched += 1

		written_below = datetime.utcfromtimestamp(id_created_utc(utils.base36decode(chunk[0]))).replace(second=0, microsecond=0) - timedelta(minutes=1)
		for minute in sorted(minute for minute in by_minute if minute < written_below):
			write_minute(output_folder, minute, by_minute.pop(minute))

		if chunk_index % 500 == 0:
			log.info(f"comments: Reply backfill fetched {count_fetched:,} comments, {chunk_index:,} of {len(chunks):,} requests")

	for minute in sorted(by_minute):
		write_minute(output_folder, minute, by_minute.pop(minute))
	return count_fetched


def backfill_replies(month_start, month_end, input_folders, output_folder, reddit):
	"""Returns how many replied-to comments were missing and how many of those Reddit returned."""
	day = month_start
	while day < month_end:
		day_folder = os.path.join(output_folder, "comments", day.strftime('%y-%m-%d'))
		if os.path.exists(day_folder):
			shutil.rmtree(day_folder)
		day += timedelta(days=1)

	ids_by_day, parents_by_day, count_lines = collect_ids(month_start, month_end, input_folders)
	missing_ids = find_missing_parents(ids_by_day, parents_by_day)
	del ids_by_day, parents_by_day
	log.info(f"comments: Read {count_lines:,} comments, {len(missing_ids):,} replied-to comments are missing, fetching them")

	count_fetched = fetch_and_write(missing_ids, month_start, month_end, output_folder, reddit)
	return len(missing_ids), count_fetched
