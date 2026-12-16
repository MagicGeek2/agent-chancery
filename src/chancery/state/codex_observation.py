def answer_item_notification(method, params):
    if method == "item/completed":
        item = params.get("item")
        return isinstance(item, dict) and item.get("type") == "agentMessage" and item.get("phase") == "final_answer"
    return method == "item/agentMessage/delta"
