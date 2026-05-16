import datetime

from agent.utils.model.llm import model_with_tools, model
from langgraph.graph import END
from agent.utils.prompts import scrapper_agent_prompt, curation_prompt
from agent.utils.state import AgentState
from langgraph.prebuilt import ToolNode
from agent.utils.tools.firecrawl import scrape_website
from agent.utils.config import config, KAFKA_TOPIC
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


tools = [scrape_website]

tool_node = ToolNode(tools)


def call_model(state: AgentState):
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
    agent_chain = scrapper_agent_prompt | model_with_tools
    # We pass the summary into the prompt template
    return {"messages": [agent_chain.invoke({
        "messages": state["messages"] + [task_message]
    })]}


def curate_data(state: AgentState):
    current_url = state["url_batches"][0] if state.get("url_batches") else "unknown"

    tool_messages = [m for m in state["messages"] if m.type == "tool"]

    if not tool_messages:
        # If we got here without a tool message, the scrape failed
        return {"error": "No data found to curate", "messages": [AIMessage(content="Curation failed: No data.")]}

    # Grab the LAST tool output (the markdown)
    raw_markdown = tool_messages[-1].content
    if "Oops, something went wrong" in raw_markdown and "| Symbol |" in raw_markdown:
        print("--- CLEANING SOFT ERROR FROM TOOL OUTPUT ---")
        # Split by the table start to ignore the error header
        parts = raw_markdown.split("| Symbol |")
        raw_markdown = "| Symbol |" + parts[-1]
        # --------------------------
    print(f"DEBUG CURATOR: Sending {len(raw_markdown)} chars to LLM.")
    retrieval_date = datetime.datetime.now().isoformat()

    # 2. Build the task for the Curator
    # We pass the metadata explicitly so the model doesn't have to guess
    human_task = f"URL: {current_url}\nDATE: {retrieval_date}\nCONTENT: {raw_markdown}"

    # FIX: Pass a dictionary, not a list
    curator_chain = curation_prompt | model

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


def kafka_producer_node(state: AgentState):
    """
    Sends the curated data to Confluent Kafka and manages the URL queue.
    """
    data_to_send = state.get("formatted_data", [])

    if not data_to_send:
        return {"error": "No data found to dispatch"}

    current_url = state["url_batches"][0]

    try:
        latest_record = data_to_send[-1]
        # Produce to Kafka
        producer.produce(topic=KAFKA_TOPIC, value=json.dumps(latest_record).encode('utf-8'))
        producer.flush()

        remaining_urls = state["url_batches"][1:]

        # We create a message with a 'reset' flag in additional_kwargs
        reset_msg = AIMessage(
            content="Context cleared for next task.",
            additional_kwargs={"reset": True}
        )

        return {
            "kafka_status": "sent",
            "url_batches": remaining_urls,
            "processed_urls": [current_url],  # Add to permanent memory
            "messages": [reset_msg]  # This triggers the 'replace' in our reducer
        }

    except Exception as e:
        print(f"Critical Producer Error: {e}")
        return {
            "kafka_status": "failed",
            "error": str(e)
        }


def should_continue(state: AgentState):
    messages = state.get("messages", [])
    if not messages:
        return END

    last_message = messages[-1]
    has_already_scraped = any(msg.type == "tool" for msg in messages)

    if has_already_scraped:
        # We CANNOT go to 'curate' yet because the tool_calls are dangling.
        # We go back to 'agent' and the Agent Node logic must handle
        # telling the LLM to stop or just ignoring the request.
        print("--- AGENT TRIED SECOND SCRAPE | FORCING AGENT TO STOP ---")
        return "curate"

    # 1. Check if the LLM requested tools
    if hasattr(last_message, "tool_calls") and last_message.tool_calls:
        # Check if we have already successfully executed a tool in this specific history
        # We look for any message of type 'tool'


            # First time scraping? Go to tools.
        return "tools"

    # 2. If the last message was the Tool result (the raw markdown)
    if last_message.type == "tool":
        # If the content is massive, don't let the agent 'think' about it,
        # go straight to curation to save tokens.
        if len(last_message.content) > 30000:
            print("--- MASSIVE DATA RECEIVED | BYPASSING AGENT TO CURATE ---")
            return "curate"

        # Otherwise, let the agent acknowledge the data before curating
        return "agent"

    # 3. Fallback: If we have data and no pending tool calls, curate.
    if state.get("url_batches"):
        return "curate"

    return END
