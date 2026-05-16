from typing import Annotated, TypedDict


def merge_unique_ordered(left: list, right: list):
    seen = set(left)
    result = left.copy()

    for item in right:
        if item not in seen:
            seen.add(item)
            result.append(item)

    return result


def manage_messages(left: list, right: list):
    # 🚨 Prevent reset if tool_calls are pending
    last_left = left[-1] if left else None
    if last_left and hasattr(last_left, "tool_calls") and last_left.tool_calls:
        return left + right

    if right and any(getattr(m, "additional_kwargs", {}).get("reset") for m in right):
        return []  # Full wipe — agent starts fresh

    # Keep only last 5 messages max
    return (left + right)[-5:]


def replace_list(left: list, right: list):
    return right


class AgentState(TypedDict):
    # Add the reducer here to ensure the 'popped' list stays updated
    url_batches: Annotated[list, replace_list]
    messages: Annotated[list, manage_messages]
    processed_urls: Annotated[list, merge_unique_ordered]
    formatted_data: Annotated[list, replace_list]
    kafka_status: str
