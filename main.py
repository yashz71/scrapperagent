from agent.utils.graph import graph

final_state = graph.invoke({
    "url_batches": [
                    "https://finance.yahoo.com/markets/stocks/most-active/?start=0&count=50",

            ],
    "messages": []
})

print("Final Processed URLs:", final_state.get("processed_urls"))
print("Final Error:", final_state.get("error"))
