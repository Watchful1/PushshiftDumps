import re
import sys
from enum import Enum
from datetime import datetime
import discord_logging

log = discord_logging.get_logger()


class FieldAction(Enum):
	OVERWRITE = 1
	OVERWRITE_NOT_NONE = 2
	OVERWRITE_IF_NONE = 3
	DONT_OVERWRITE = 4
	DELETE = 5
	SPECIAL = 6
	SPECIAL_NO_OVERWRITE = 7
	ALLOW = 8
	ALLOW_EMPTY = 9


class ObjectType(Enum):
	COMMENT = 1
	SUBMISSION = 2


field_actions = {
	ObjectType.COMMENT: {
		"_meta": FieldAction.OVERWRITE,
		"all_awardings": FieldAction.OVERWRITE_NOT_NONE,
		"approved": FieldAction.DELETE,
		"approved_at_utc": FieldAction.SPECIAL_NO_OVERWRITE,
		"approved_by": FieldAction.SPECIAL_NO_OVERWRITE,
		"archived": FieldAction.OVERWRITE,
		"associated_award": FieldAction.ALLOW_EMPTY,
		"author": FieldAction.OVERWRITE_IF_NONE,
		"author_cakeday": FieldAction.DONT_OVERWRITE,
		"author_created_delta": FieldAction.OVERWRITE_IF_NONE,
		"author_created_utc": FieldAction.OVERWRITE_IF_NONE,
		"author_flair_background_color": FieldAction.OVERWRITE_IF_NONE,
		"author_flair_css_class": FieldAction.OVERWRITE_IF_NONE,
		"author_flair_richtext": FieldAction.OVERWRITE_IF_NONE,
		"author_flair_template_id": FieldAction.OVERWRITE_IF_NONE,
		"author_flair_text": FieldAction.OVERWRITE_IF_NONE,
		"author_flair_text_color": FieldAction.OVERWRITE_IF_NONE,
		"author_flair_type": FieldAction.OVERWRITE_IF_NONE,
		"author_fullname": FieldAction.OVERWRITE_IF_NONE,
		"author_is_blocked": FieldAction.SPECIAL_NO_OVERWRITE,
		"author_patreon_flair": FieldAction.OVERWRITE,
		"author_premium": FieldAction.OVERWRITE,
		"awarders": FieldAction.OVERWRITE_IF_NONE,
		"ban_note": FieldAction.DELETE,
		"banned_at_utc": FieldAction.SPECIAL_NO_OVERWRITE,
		"banned_by": FieldAction.SPECIAL_NO_OVERWRITE,
		"body": FieldAction.SPECIAL,
		"body_html": FieldAction.DELETE,
		"body_sha1": FieldAction.OVERWRITE_NOT_NONE,
		"can_gild": FieldAction.OVERWRITE,
		"can_mod_post": FieldAction.SPECIAL_NO_OVERWRITE,
		"collapsed": FieldAction.OVERWRITE,
		"collapsed_because_crowd_control": FieldAction.SPECIAL_NO_OVERWRITE,
		"collapsed_reason": FieldAction.OVERWRITE,
		"collapsed_reason_code": FieldAction.OVERWRITE,
		"comment_type": FieldAction.OVERWRITE_NOT_NONE,
		"controversiality": FieldAction.OVERWRITE,
		"created": FieldAction.OVERWRITE_IF_NONE,
		"created_utc": FieldAction.OVERWRITE_IF_NONE,
		"depth": FieldAction.OVERWRITE_IF_NONE,
		"distinguished": FieldAction.OVERWRITE,
		"downs": FieldAction.OVERWRITE_IF_NONE,
		"editable": FieldAction.OVERWRITE,
		"edited": FieldAction.OVERWRITE_NOT_NONE,
		"edited_on": FieldAction.ALLOW,
		"expression_asset_data": FieldAction.OVERWRITE_NOT_NONE,
		"gilded": FieldAction.OVERWRITE_NOT_NONE,
		"gildings": FieldAction.OVERWRITE_NOT_NONE,
		"id": FieldAction.ALLOW,
		"ignore_reports": FieldAction.DELETE,
		"is_submitter": FieldAction.DONT_OVERWRITE,
		"likes": FieldAction.OVERWRITE_NOT_NONE,
		"link_author": FieldAction.OVERWRITE_IF_NONE,
		"link_id": FieldAction.ALLOW,
		"link_permalink": FieldAction.OVERWRITE_IF_NONE,
		"link_title": FieldAction.OVERWRITE_IF_NONE,
		"link_url": FieldAction.OVERWRITE_NOT_NONE,
		"locked": FieldAction.OVERWRITE,
		"media_id": FieldAction.OVERWRITE_IF_NONE,
		"media_metadata": FieldAction.OVERWRITE,
		"mod_note": FieldAction.ALLOW_EMPTY,
		"mod_reason_by": FieldAction.SPECIAL_NO_OVERWRITE,
		"mod_reason_title": FieldAction.SPECIAL_NO_OVERWRITE,
		"mod_reports": FieldAction.SPECIAL_NO_OVERWRITE,
		"mod_reports_dismissed": FieldAction.SPECIAL_NO_OVERWRITE,
		"name": FieldAction.OVERWRITE_IF_NONE,
		"nest_level": FieldAction.OVERWRITE_NOT_NONE,
		"no_follow": FieldAction.OVERWRITE,
		"num_comments": FieldAction.OVERWRITE_NOT_NONE,
		"num_reports": FieldAction.SPECIAL_NO_OVERWRITE,
		"over_18": FieldAction.OVERWRITE,
		"parent_id": FieldAction.OVERWRITE_IF_NONE,
		"permalink": FieldAction.DONT_OVERWRITE,
		"profile_img": FieldAction.OVERWRITE_NOT_NONE,
		"profile_over_18": FieldAction.OVERWRITE_NOT_NONE,
		"quarantine": FieldAction.OVERWRITE_IF_NONE,
		"removal_reason": FieldAction.SPECIAL,
		"removed": FieldAction.DELETE,
		"replies": FieldAction.OVERWRITE_IF_NONE,
		"report_reasons": FieldAction.SPECIAL_NO_OVERWRITE,
		"retrieved_on": FieldAction.SPECIAL,
		"retrieved_utc": FieldAction.SPECIAL,
		"rte_mode": FieldAction.OVERWRITE_NOT_NONE,
		"saved": FieldAction.SPECIAL_NO_OVERWRITE,
		"score": FieldAction.SPECIAL,
		"score_hidden": FieldAction.OVERWRITE,
		"send_replies": FieldAction.OVERWRITE,
		"spam": FieldAction.DELETE,
		"stickied": FieldAction.OVERWRITE,
		"subreddit": FieldAction.OVERWRITE_NOT_NONE,
		"subreddit_id": FieldAction.OVERWRITE_NOT_NONE,
		"subreddit_name_prefixed": FieldAction.OVERWRITE_NOT_NONE,
		"subreddit_type": FieldAction.DONT_OVERWRITE,
		"top_awarded_type": FieldAction.ALLOW_EMPTY,
		"total_awards_received": FieldAction.OVERWRITE_NOT_NONE,
		"treatment_tags": FieldAction.OVERWRITE_NOT_NONE,
		"unrepliable_reason": FieldAction.OVERWRITE_NOT_NONE,
		"ups": FieldAction.OVERWRITE_NOT_NONE,
		"user_reports": FieldAction.SPECIAL_NO_OVERWRITE,
		"user_reports_dismissed": FieldAction.SPECIAL_NO_OVERWRITE,
		"updated_on": FieldAction.SPECIAL,
		"updated_utc": FieldAction.SPECIAL,
		"utc_datetime_str": FieldAction.DELETE,
	},
	ObjectType.SUBMISSION: {
		"_meta": FieldAction.OVERWRITE,
		"ad_business": FieldAction.OVERWRITE_NOT_NONE,
		"ad_promoted_user_posts": FieldAction.OVERWRITE_NOT_NONE,
		"ad_supplementary_text_md": FieldAction.OVERWRITE_NOT_NONE,
		"ad_user_targeting": FieldAction.OVERWRITE_NOT_NONE,
		"adserver_click_url": FieldAction.ALLOW_EMPTY,
		"adserver_imp_pixel": FieldAction.ALLOW_EMPTY,
		"all_awardings": FieldAction.OVERWRITE_NOT_NONE,
		"allow_live_comments": FieldAction.OVERWRITE,
		"app_store_data": FieldAction.ALLOW_EMPTY,
		"approved": FieldAction.DELETE,
		"approved_at_utc": FieldAction.SPECIAL_NO_OVERWRITE,
		"approved_by": FieldAction.SPECIAL_NO_OVERWRITE,
		"archived": FieldAction.ALLOW_EMPTY,
		"author": FieldAction.OVERWRITE_IF_NONE,
		"author_cakeday": FieldAction.DONT_OVERWRITE,
		"author_created_delta": FieldAction.OVERWRITE_IF_NONE,
		"author_created_utc": FieldAction.OVERWRITE_IF_NONE,
		"author_flair_background_color": FieldAction.OVERWRITE_NOT_NONE,
		"author_flair_css_class": FieldAction.OVERWRITE_NOT_NONE,
		"author_flair_richtext": FieldAction.OVERWRITE_NOT_NONE,
		"author_flair_template_id": FieldAction.OVERWRITE_NOT_NONE,
		"author_flair_text": FieldAction.OVERWRITE_NOT_NONE,
		"author_flair_text_color": FieldAction.OVERWRITE_NOT_NONE,
		"author_flair_type": FieldAction.OVERWRITE_NOT_NONE,
		"author_fullname": FieldAction.OVERWRITE_NOT_NONE,
		"author_id": FieldAction.OVERWRITE_NOT_NONE,
		"author_is_blocked": FieldAction.SPECIAL_NO_OVERWRITE,
		"author_patreon_flair": FieldAction.OVERWRITE,
		"author_premium": FieldAction.OVERWRITE,
		"awarders": FieldAction.ALLOW_EMPTY,
		"ban_note": FieldAction.DELETE,
		"banned_at_utc": FieldAction.SPECIAL_NO_OVERWRITE,
		"banned_by": FieldAction.SPECIAL_NO_OVERWRITE,
		"call_to_action": FieldAction.OVERWRITE,
		"campaign_id": FieldAction.ALLOW_EMPTY,
		"can_gild": FieldAction.OVERWRITE,
		"can_mod_post": FieldAction.SPECIAL_NO_OVERWRITE,
		"category": FieldAction.OVERWRITE_NOT_NONE,
		"clicked": FieldAction.SPECIAL_NO_OVERWRITE,
		"collections": FieldAction.OVERWRITE_NOT_NONE,
		"content_categories": FieldAction.OVERWRITE_NOT_NONE,
		"contest_mode": FieldAction.OVERWRITE,
		"created": FieldAction.OVERWRITE_IF_NONE,
		"created_utc": FieldAction.OVERWRITE_IF_NONE,
		"crosspost_parent": FieldAction.OVERWRITE_NOT_NONE,
		"crosspost_parent_list": FieldAction.OVERWRITE_NOT_NONE,
		"crosspost_parent_id": FieldAction.OVERWRITE_NOT_NONE,
		"discussion_type": FieldAction.OVERWRITE_NOT_NONE,
		"distinguished": FieldAction.OVERWRITE,
		"domain": FieldAction.OVERWRITE_NOT_NONE,
		"domain_override": FieldAction.OVERWRITE_NOT_NONE,
		"downs": FieldAction.SPECIAL_NO_OVERWRITE,
		"edited": FieldAction.OVERWRITE,
		"edited_on": FieldAction.ALLOW,
		"embed_type": FieldAction.OVERWRITE_NOT_NONE,
		"embed_url": FieldAction.OVERWRITE_NOT_NONE,
		"event_end": FieldAction.OVERWRITE_NOT_NONE,
		"event_is_live": FieldAction.OVERWRITE_NOT_NONE,
		"event_start": FieldAction.OVERWRITE_NOT_NONE,
		"events": FieldAction.ALLOW_EMPTY,
		"eventsOnRender": FieldAction.ALLOW_EMPTY,
		"gallery_data": FieldAction.OVERWRITE_NOT_NONE,
		"gilded": FieldAction.OVERWRITE_NOT_NONE,
		"gildings": FieldAction.OVERWRITE_NOT_NONE,
		"hidden": FieldAction.SPECIAL_NO_OVERWRITE,
		"hide_score": FieldAction.OVERWRITE,
		"href_url": FieldAction.DONT_OVERWRITE,
		"id": FieldAction.ALLOW,
		"ignore_reports": FieldAction.DELETE,
		"impression_id": FieldAction.ALLOW_EMPTY,
		"impression_id_str": FieldAction.ALLOW_EMPTY,
		"is_blank": FieldAction.ALLOW_EMPTY,
		"is_created_from_ads_ui": FieldAction.OVERWRITE_NOT_NONE,
		"is_crosspostable": FieldAction.OVERWRITE,
		"is_gallery": FieldAction.OVERWRITE_NOT_NONE,
		"is_meta": FieldAction.OVERWRITE,
		"is_original_content": FieldAction.OVERWRITE,
		"is_reddit_media_domain": FieldAction.OVERWRITE,
		"is_robot_indexable": FieldAction.OVERWRITE,
		"is_self": FieldAction.DONT_OVERWRITE,
		"is_survey_ad": FieldAction.ALLOW_EMPTY,
		"is_video": FieldAction.OVERWRITE,
		"location_lat": FieldAction.OVERWRITE_NOT_NONE,
		"location_long": FieldAction.OVERWRITE_NOT_NONE,
		"location_name": FieldAction.OVERWRITE_NOT_NONE,
		"likes": FieldAction.OVERWRITE_NOT_NONE,
		"link_flair_background_color": FieldAction.OVERWRITE_NOT_NONE,
		"link_flair_css_class": FieldAction.OVERWRITE_NOT_NONE,
		"link_flair_richtext": FieldAction.OVERWRITE_NOT_NONE,
		"link_flair_template_id": FieldAction.OVERWRITE_NOT_NONE,
		"link_flair_text": FieldAction.OVERWRITE_NOT_NONE,
		"link_flair_text_color": FieldAction.OVERWRITE_NOT_NONE,
		"link_flair_type": FieldAction.OVERWRITE_NOT_NONE,
		"locked": FieldAction.OVERWRITE,
		"media": FieldAction.OVERWRITE_NOT_NONE,
		"media_embed": FieldAction.OVERWRITE_NOT_NONE,
		"media_metadata": FieldAction.OVERWRITE_NOT_NONE,
		"media_only": FieldAction.OVERWRITE,
		"mobile_ad_url": FieldAction.OVERWRITE_NOT_NONE,
		"mod_note": FieldAction.SPECIAL_NO_OVERWRITE,
		"mod_reason_by": FieldAction.SPECIAL_NO_OVERWRITE,
		"mod_reason_title": FieldAction.SPECIAL_NO_OVERWRITE,
		"mod_reports": FieldAction.SPECIAL_NO_OVERWRITE,
		"mod_reports_dismissed": FieldAction.SPECIAL_NO_OVERWRITE,
		"name": FieldAction.OVERWRITE_IF_NONE,
		"no_follow": FieldAction.OVERWRITE,
		"num_comments": FieldAction.OVERWRITE_NOT_NONE,
		"num_crossposts": FieldAction.OVERWRITE,
		"num_duplicates": FieldAction.OVERWRITE,
		"num_reports": FieldAction.SPECIAL_NO_OVERWRITE,
		"original_link": FieldAction.ALLOW_EMPTY,
		"outbound_link": FieldAction.OVERWRITE_NOT_NONE,
		"over_18": FieldAction.OVERWRITE,
		"parent_whitelist_status": FieldAction.OVERWRITE,
		"permalink": FieldAction.DONT_OVERWRITE,
		"pinned": FieldAction.ALLOW_EMPTY,
		"poll_data": FieldAction.OVERWRITE_NOT_NONE,
		"post_hint": FieldAction.OVERWRITE,
		"preview": FieldAction.OVERWRITE_NOT_NONE,
		"profile_img": FieldAction.OVERWRITE_NOT_NONE,
		"previous_selftext": FieldAction.ALLOW,
		"priority_id": FieldAction.ALLOW_EMPTY,
		"product_ids": FieldAction.ALLOW_EMPTY,
		"promo_layout": FieldAction.OVERWRITE,
		"promoted": FieldAction.ALLOW_EMPTY,
		"promoted_by": FieldAction.ALLOW_EMPTY,
		"promoted_display_name": FieldAction.ALLOW_EMPTY,
		"promoted_url": FieldAction.ALLOW_EMPTY,
		"pwls": FieldAction.OVERWRITE,
		"quarantine": FieldAction.DONT_OVERWRITE,
		"removal_reason": FieldAction.SPECIAL,
		"removed": FieldAction.DELETE,
		"removed_by": FieldAction.SPECIAL_NO_OVERWRITE,
		"removed_by_category": FieldAction.OVERWRITE,
		"report_reasons": FieldAction.SPECIAL_NO_OVERWRITE,
		"retrieved_on": FieldAction.SPECIAL,
		"retrieved_utc": FieldAction.SPECIAL,
		"rte_mode": FieldAction.OVERWRITE_NOT_NONE,
		"saved": FieldAction.SPECIAL_NO_OVERWRITE,
		"score": FieldAction.SPECIAL,
		"secure_media": FieldAction.OVERWRITE_NOT_NONE,
		"secure_media_embed": FieldAction.OVERWRITE_NOT_NONE,
		"selftext": FieldAction.SPECIAL,
		"selftext_html": FieldAction.DELETE,
		"send_replies": FieldAction.OVERWRITE,
		"show_media": FieldAction.ALLOW,
		"sk_ad_network_data": FieldAction.ALLOW_EMPTY,
		"spam": FieldAction.DELETE,
		"spoiler": FieldAction.OVERWRITE,
		"stickied": FieldAction.OVERWRITE,
		"subcaption": FieldAction.OVERWRITE,
		"subreddit": FieldAction.OVERWRITE_NOT_NONE,
		"subreddit_id": FieldAction.OVERWRITE_NOT_NONE,
		"subreddit_name_prefixed": FieldAction.OVERWRITE_NOT_NONE,
		"subreddit_subscribers": FieldAction.OVERWRITE_IF_NONE,
		"subreddit_type": FieldAction.DONT_OVERWRITE,
		"suggested_sort": FieldAction.OVERWRITE,
		"third_party_trackers": FieldAction.ALLOW_EMPTY,
		"third_party_tracking": FieldAction.ALLOW_EMPTY,
		"third_party_tracking_2": FieldAction.ALLOW_EMPTY,
		"thumbnail": FieldAction.OVERWRITE_NOT_NONE,
		"thumbnail_height": FieldAction.OVERWRITE_NOT_NONE,
		"thumbnail_width": FieldAction.OVERWRITE_NOT_NONE,
		"title": FieldAction.DONT_OVERWRITE,
		"top_awarded_type": FieldAction.OVERWRITE,
		"total_awards_received": FieldAction.OVERWRITE_NOT_NONE,
		"treatment_tags": FieldAction.OVERWRITE_NOT_NONE,
		"tournament_data": FieldAction.OVERWRITE_NOT_NONE,
		"unrepliable_reason": FieldAction.OVERWRITE_NOT_NONE,
		"updated_on": FieldAction.SPECIAL,
		"updated_utc": FieldAction.SPECIAL,
		"ups": FieldAction.OVERWRITE_NOT_NONE,
		"upvote_ratio": FieldAction.OVERWRITE,
		"url": FieldAction.OVERWRITE_NOT_NONE,
		"url_overridden_by_dest": FieldAction.OVERWRITE_NOT_NONE,
		"user_reports": FieldAction.SPECIAL_NO_OVERWRITE,
		"user_reports_dismissed": FieldAction.SPECIAL_NO_OVERWRITE,
		"utc_datetime_str": FieldAction.DELETE,
		"view_count": FieldAction.ALLOW_EMPTY,
		"visited": FieldAction.SPECIAL_NO_OVERWRITE,
		"websocket_url": FieldAction.OVERWRITE_NOT_NONE,
		"whitelist_status": FieldAction.OVERWRITE,
		"wls": FieldAction.OVERWRITE,
	},
}


def is_empty(value):
	return value is None \
		or value == "" \
		or value == "[deleted]" \
		or value == "[removed]" \
		or value == [] \
		or value == {} \
		or value is False \
		or value == 0


def replace(match):
	if match.group(0) == "amp;": return ""
	if match.group(0) == "&lt;": return "<"
	if match.group(0) == "&gt;": return ">"
	log.warning(f"Unknown group: {match}")
	sys.exit(2)


unencode_regex = re.compile(r"amp;|&lt;|&gt;")


def merge_fields(existing_obj, new_obj, obj_type):
	unmatched_field = False
	type_actions = field_actions[obj_type]
	for key, new_value in new_obj.items():
		action = type_actions.get(key)

		original_value = existing_obj.get(key)
		if new_value != original_value:
			# if isinstance(new_value, str) and unencode_regex.search(new_value):
			# 	new_value_no_encode = unencode_regex.sub(replace, new_value)
			# 	if new_value_no_encode == original_value:
			# 		continue
			if action == FieldAction.OVERWRITE:
				existing_obj[key] = new_value
			elif action == FieldAction.OVERWRITE_NOT_NONE:
				if not is_empty(new_value):
					existing_obj[key] = new_value
			elif action == FieldAction.OVERWRITE_IF_NONE:
				if is_empty(original_value):
					existing_obj[key] = new_value
			elif action == FieldAction.SPECIAL:
				if key == "body":
					if not is_empty(new_value):
						if 'previous_body' in existing_obj:
							existing_obj['previous_body'] = original_value
						existing_obj['body'] = new_value
				elif key == "score":
					if not is_empty(new_value):
						if is_empty(original_value) or abs(new_value) > abs(original_value):
							existing_obj['score'] = new_value
				elif key == "selftext":
					if not is_empty(new_value):
						if 'previous_selftext' not in existing_obj:
							existing_obj['previous_selftext'] = original_value
						existing_obj['selftext'] = new_value
				elif key == "removal_reason" and new_value in ["legal", None]:
					existing_obj[key] = new_value
				elif key in ["retrieved_on", "retrieved_utc"]:
					prev_retrieved_on = existing_obj["retrieved_on"]
					if new_value < prev_retrieved_on:
						existing_obj["retrieved_on"] = new_value
						existing_obj["updated_on"] = prev_retrieved_on
					if new_value > prev_retrieved_on:
						existing_obj["updated_on"] = new_value
				elif key in ["updated_on", "updated_utc"]:
					if new_value > existing_obj["updated_on"]:
						existing_obj["updated_on"] = new_value
				else:
					log.info(f"{new_obj['id']} unmatched special: {key}: {original_value} != {new_value}")
					unmatched_field = True
			elif action == FieldAction.DELETE or action == FieldAction.DONT_OVERWRITE or action == FieldAction.SPECIAL_NO_OVERWRITE:
				pass
			elif action == FieldAction.ALLOW and (original_value is None or new_value is None):
				# One copy doesn't have the field, so there is no conflict. Keep the value there is.
				if original_value is None:
					existing_obj[key] = new_value
			elif action == FieldAction.ALLOW_EMPTY and is_empty(new_value) and is_empty(original_value):
				if original_value is None:
					existing_obj[key] = new_value
			else:
				log.info(f"{new_obj['id']} unmatched no action: {key}|{action}: {original_value} != {new_value}")
				unmatched_field = True
		elif action is None:
			log.info(f"{new_obj['id']} matched no action: {key}: {new_value}")
			unmatched_field = True

	return unmatched_field


def parse_fields(new_obj, obj_type):
	keys_to_delete = []
	keys_to_add = []
	unmatched_field = False
	type_actions = field_actions[obj_type]
	for key, new_value in new_obj.items():
		action = type_actions.get(key)
		if action is not None:
			if action == FieldAction.DELETE:
				keys_to_delete.append(key)
			elif action == FieldAction.ALLOW_EMPTY:
				if not is_empty(new_value):
					log.info(f"{new_obj['id']} not empty: {key}: {new_value}")
					unmatched_field = True
					keys_to_delete.append(key)
			elif action == FieldAction.SPECIAL:
				if key in ["retrieved_on", "body", "selftext", "updated_on", "score"]:
					pass
				elif key == "removal_reason" and new_value in ["legal", None]:
					pass
				elif key == "retrieved_utc":
					keys_to_add.append(("retrieved_on", new_value))
					keys_to_delete.append(key)
				elif key == "updated_utc":
					keys_to_add.append(("updated_on", new_value))
					keys_to_delete.append(key)
				else:
					log.info(f"{new_obj['id']} special no match: {key}: {new_value}")
					unmatched_field = True
					keys_to_delete.append(key)
			elif action == FieldAction.SPECIAL_NO_OVERWRITE:
				if key in ["can_mod_post", "saved", "clicked", "visited", "author_is_blocked", "hidden"]:
					new_obj[key] = False
				elif key in ["banned_at_utc", "banned_by", "approved_at_utc", "approved_by", "user_reports_dismissed", "mod_reports_dismissed", "removed_by", "mod_note", "mod_reason_by", "mod_reason_title", "collapsed_because_crowd_control"]:
					new_obj[key] = None
				elif key in ["num_reports", "downs"]:
					new_obj[key] = 0
				elif key in ["report_reasons", "user_reports", "mod_reports"]:
					new_obj[key] = []
				else:
					log.info(f"{new_obj['id']} special no overwrite no match: {key}: {new_value}")
					unmatched_field = True
					keys_to_delete.append(key)
		else:
			log.info(f"{new_obj['id']} no action: {key}: {new_value}")
			unmatched_field = True

	for key in keys_to_delete:
		del new_obj[key]

	for key, value in keys_to_add:
		new_obj[key] = value

	if 'retrieved_on' not in new_obj:
		new_obj['retrieved_on'] = int(datetime.utcnow().timestamp())

	return unmatched_field
