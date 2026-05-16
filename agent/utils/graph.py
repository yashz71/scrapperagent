from langgraph.graph import StateGraph, START, END
from agent.utils.state import AgentState
from agent.utils.news_node import call_news_model, curate_news, news_kafka_producer_node, news_tool_node, news_should_continue
from agent.utils.nodes import call_model, tool_node, curate_data, kafka_producer_node, should_continue
subgraph_builder = StateGraph(AgentState)
subgraph_builder.add_node("news_agent", call_news_model)
subgraph_builder.add_node("news_curate", curate_news)
subgraph_builder.add_node("news_kafka_producer", news_kafka_producer_node)
subgraph_builder.add_node("news_tool", news_tool_node)

subgraph_builder.add_edge(START, "news_agent")

subgraph_builder.add_conditional_edges(
    "news_agent",
    news_should_continue,
    {
        "news_tool": "news_tool",
        "news_curate": "news_curate",
        "news_agent": "news_agent",
        END: END
    }
)
subgraph_builder.add_edge("news_tool", "news_agent")

# After curation, ALWAYS go to Kafka producer
subgraph_builder.add_edge("news_curate", "news_kafka_producer")

# After Kafka dispatch, go back to agent to pick up the next URL from url_batches
subgraph_builder.add_edge("news_kafka_producer", "news_agent")


news_subgraph = subgraph_builder.compile()

general_subgraph = StateGraph(AgentState)
# Add all nodes
general_subgraph.add_node("agent", call_model)
general_subgraph.add_node("tools", tool_node)
general_subgraph.add_node("curate", curate_data)
general_subgraph.add_node("kafka_producer", kafka_producer_node)
# Define the sequence
general_subgraph.add_edge(START, "agent")
general_subgraph.add_conditional_edges(
    "agent",
    should_continue,
    {
        "tools": "tools",
        "curate": "curate",
        "agent": "agent",
        END: END
    }
)

# Tool results go back to agent to confirm processing
general_subgraph.add_edge("tools", "agent")

# After curation, ALWAYS go to Kafka producer
general_subgraph.add_edge("curate", "kafka_producer")

# After Kafka dispatch, go back to agent to pick up the next URL from url_batches
general_subgraph.add_edge("kafka_producer", "agent")

general_subgraph = general_subgraph.compile()


def route_orchestrator(state: AgentState):
    if not state.get("url_batches"):
        return END

    url = state["url_batches"][0].lower()

    news_domains = ["reuters.com", "bloomberg.com", "cnbc.com", "ft.com"]

    if any(domain in url for domain in news_domains):
        return "news"

    return "general"


workflow = StateGraph(AgentState)

workflow.add_node("news_subgraph", news_subgraph)
workflow.add_node("general_subgraph", general_subgraph)

# Initial routing
workflow.add_conditional_edges(
    START,
    route_orchestrator,
    {
        "news": "news_subgraph",
        "general": "general_subgraph",
        END: END
    }
)

# Loop routing AFTER each subgraph
workflow.add_conditional_edges(
    "news_subgraph",
    route_orchestrator,
    {
        "news": "news_subgraph",
        "general": "general_subgraph",
        END: END
    }
)

workflow.add_conditional_edges(
    "general_subgraph",
    route_orchestrator,
    {
        "news": "news_subgraph",
        "general": "general_subgraph",
        END: END
    }
)

graph = workflow.compile()
