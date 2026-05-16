import datetime

from agent.utils.model.llm import model, news_model_with_tools
from langgraph.graph import END
from agent.utils.prompts import news_curation_prompt, news_scrapper_agent_prompt
from agent.utils.state import AgentState
from langgraph.prebuilt import ToolNode
from agent.utils.tools.news_scrape import news_scrapper
from agent.utils.config import config
from confluent_kafka import Producer
import json
from langchain_core.messages import AIMessage, HumanMessage

producer = Producer(config)


def delivery_report(err, msg):
    """Callback for message delivery results."""
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")


news_tool_node = ToolNode([news_scrapper])


def call_news_model(state: AgentState):
    """Passes the current state (history + summary) to the LLM."""
    print(f"--- AGENT ACTIVE | BATCH SIZE: {state.get('url_batches', [])} ---")
    print(f"Current History Length: {len(state['messages'])}")

    if not state.get("url_batches"):
        print("--- AGENT FINISHED | NO MORE URLS ---")
        return {"messages": []}
    current_url = state["url_batches"][0]

    # Safety Check: Did we already do this?
    if current_url in state.get("processed_urls", []):
        print(f"Skipping {current_url}, already processed.")
        # Logic to move to next URL immediately
        return {"url_batches": state["url_batches"][1:]}

    task_message = HumanMessage(content=f"Please scrape this URL: {current_url}")
    agent_chain = news_scrapper_agent_prompt | news_model_with_tools
    # We pass the summary into the prompt template
    return {"messages": [agent_chain.invoke({
        "messages": state["messages"] + [task_message]
    })]}


def curate_news(state: AgentState):
    current_url = state["url_batches"][0] if state.get("url_batches") else "unknown"

    tool_messages = [m for m in state["messages"] if m.type == "tool"]

    if not tool_messages:
        # If we got here without a tool message, the scrape failed
        return {"error": "No data found to curate", "messages": [AIMessage(content="Curation failed: No data.")]}

    # Grab the LAST tool output (the markdown)
    raw_markdown = tool_messages[-1].content

    print(f"DEBUG CURATOR: Sending {len(raw_markdown)} chars to LLM.")
    retrieval_date = datetime.datetime.now().isoformat()

    # 2. Build the task for the Curator
    # We pass the metadata explicitly so the model doesn't have to guess
    human_task = f"URL: {current_url}\nDATE: {retrieval_date}\nCONTENT: {raw_markdown}"

    # FIX: Pass a dictionary, not a list
    curator_chain = news_curation_prompt | model

    structured_response = curator_chain.invoke({
        "messages": [
            HumanMessage(content=human_task)
        ]
    })

    # Clean up the string to ensure it's pure JSON
    clean_content = structured_response.content.replace("```json", "").replace("```", "").strip()

    try:
        # We parse it to a dict here to ensure it's valid before Kafka gets it
        json_data = json.loads(clean_content)

        # Reset context window and move data forward

        return {
            "formatted_data": [json_data],
            # DO NOT return a reset message here.
            # Just return the new curated message to add to the history.
            "messages": [AIMessage(content="Curation complete.")]
        }
    except Exception as e:
        print(f"JSON Parsing Error: {e}")
        return {"error": "Failed to parse curated data", "kafka_status": "failed"}


def news_kafka_producer_node(state: AgentState):
    """
    Sends news data (single or multiple articles) to Kafka.
    Handles batching safely and updates URL queue.
    """
    data_to_send = state.get("formatted_data", [])

    if not data_to_send:
        return {"error": "No data found to dispatch"}

    current_url = state["url_batches"][0] if state.get("url_batches") else "unknown"

    try:
        records_sent = 0

        for record in data_to_send:
            # Handle new tool structure
            articles = record.get("articles", [])

            # Fallback: if old format slips through
            if not articles:
                articles = [record]

            for article in articles:
                try:
                    # Add lineage metadata (VERY useful)
                    article["source_url"] = current_url

                    producer.produce(
                        topic="news_bronze",
                        value=json.dumps(article).encode("utf-8")
                    )
                    records_sent += 1

                except Exception as e:
                    print(f"Error producing article: {e}")
                    continue

        # Flush ONCE (not per message)
        producer.flush()

        remaining_urls = state["url_batches"][1:] if state.get("url_batches") else []

        if not remaining_urls:
            return {
                "kafka_status": "sent",
                "records_sent": records_sent,
                "url_batches": [],
                "processed_urls": [current_url],
                "messages": [AIMessage(content="All URLs processed.")]
            }

        # Reset context for next URL
        reset_msg = AIMessage(
            content="Context cleared for next task.",
            additional_kwargs={"reset": True}
        )

        return {
            "kafka_status": "sent",
            "records_sent": records_sent,
            "url_batches": remaining_urls,
            "processed_urls": [current_url],
            "messages": [reset_msg]
        }

    except Exception as e:
        print(f"Critical Producer Error: {e}")
        return {
            "kafka_status": "failed",
            "error": str(e)
        }

def news_should_continue(state: AgentState):
    messages = state.get("messages", [])
    if not messages:
        return END

    last_message = messages[-1]

    # 1. Check if the LLM requested tools
    if hasattr(last_message, "tool_calls") and last_message.tool_calls:
        # Check if we have already successfully executed a tool in this specific history
        # We look for any message of type 'tool'
        has_already_scraped = any(msg.type == "tool" for msg in messages)

        if has_already_scraped:
            # We CANNOT go to 'curate' yet because the tool_calls are dangling.
            # We go back to 'agent' and the Agent Node logic must handle
            # telling the LLM to stop or just ignoring the request.
            print("--- AGENT TRIED SECOND SCRAPE | FORCING AGENT TO STOP ---")
            return "news_curate"

            # First time scraping? Go to tools.
        return "news_tool"

    # 2. If the last message was the Tool result (the raw markdown)
    if last_message.type == "tool":
        # If the content is massive, don't let the agent 'think' about it,
        # go straight to curation to save tokens.
        if len(last_message.content) > 30000:
            print("--- MASSIVE DATA RECEIVED | BYPASSING AGENT TO CURATE ---")
            return "news_curate"

        # Otherwise, let the agent acknowledge the data before curating
        return "news_agent"

    # 3. Fallback: If we have data and no pending tool calls, curate.
    if state.get("url_batches"):
        return "news_curate"

    return END
