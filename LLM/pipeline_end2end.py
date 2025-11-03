from typing import Union, List, Dict, Generator, cast, Optional
import copy
import json
import time
import urllib

from sqlalchemy import create_engine
from pydantic import SecretStr
from langchain_openai import AzureChatOpenAI
from langchain_community.utilities import SQLDatabase
from langchain_core.output_parsers import StrOutputParser
from langchain_core.messages import SystemMessage, AnyMessage, AIMessageChunk
from langchain_core.runnables import RunnablePassthrough
from langgraph.graph import StateGraph, START, MessagesState, END
from langgraph.prebuilt import ToolNode, tools_condition

from src.utils import read_json, parse_from_json
from llm_configs import *

# It's recommended to set your OpenAI API key as an environment variable
# os.environ["OPENAI_API_KEY"] = "your_openai_api_key"

# --- 1. Construct the ODBC Connection String ---
# This part is similar to your original code, but we build it as a single string.
ODBC_CONN_STR = (
    f"DRIVER={{{DRIVER}}};"
    f"SERVER={SERVER};"
    f"DATABASE={DATABASE};"
    f"UID={USERNAME};"
    f"PWD={PASSWORD};"
    f"Encrypt=yes;"
    f"TrustServerCertificate=no;"
    f"Authentication=ActiveDirectoryPassword;"
)

# --- 2. Create the SQLAlchemy Engine for LangChain ---
# The connection string needs to be URL-encoded to be passed safely in the URI.
QUOTED_CONN_STR = urllib.parse.quote_plus(ODBC_CONN_STR)
ENGINE_URI = f"mssql+pyodbc:///?odbc_connect={QUOTED_CONN_STR}"

print("Creating SQLAlchemy engine...")
DATABASE = SQLDatabase(create_engine(ENGINE_URI))
print("Engine created.")


CATEGORY_TO_FEATURES = read_json("resources/data/processed/category_to_features.json")
with open("resources/prompts/ROUTER_TEMPLATE.txt", "r", encoding="utf-8") as f:
    ROUTER_TEMPLATE = f.read().strip()


LLM = AzureChatOpenAI(
    azure_deployment="gpt-4o-std",  # or your deployment
    api_version="2023-05-15",  # or your api version
    api_key=SecretStr(f"{OPEN_API_KEY}"),
    azure_endpoint="https://batch-4o.openai.azure.com/",
)

PARSER = StrOutputParser()


def format_router_prompt(
    state: MessagesState
) -> str:
    history = []
    current_message = ""
    for message in state["messages"][::-1]:
        if message.type == "human" and current_message == "":
            current_message = cast(str, message.content)
            continue
        if current_message and message.type in ["human", "system"]:
            history.append(f"{message.type.capitalize()}: {message.content}")
        elif current_message and message.type == "ai" and not getattr(message, "tool_calls", None):
            history.append(f"AI: {message.content}")

    return ROUTER_TEMPLATE.format(
        history="\n".join(history),
        current_message=current_message,
    )
    

def process_db_response(
    response: Union[str, list],
    max_res_str_len: Optional[int] = None
) -> list:
    if not response:
        return []
    if isinstance(response, str):
        response = list(eval(response))
    if max_res_str_len and len(str(response)) > max_res_str_len:
        cut_off_len = int(max_res_str_len/len(str(response))*len(response))
        response = response[:cut_off_len]
    return response


def get_features_list(
    category: str,
) -> str:
    """Retrieves a JSON string of relevant features and their scoring rules for a given product category. If the category is not found, it returns a simple string indicating that no information is available.

    Args:
        category (str): The product category for which to retrieve the features list (e.g., "shampoo").

    Returns:
        str: A JSON string representing a list of feature dictionaries, or a message indicating
             that the category was not found. Each dictionary in the list has the following structure: `feature_name` (str): The name of the feature; `value_description` (str): The scoring rule associated with the feature.
    """
    features_list = CATEGORY_TO_FEATURES.get(category, {})
    return json.dumps(
        features_list, 
        indent=2, ensure_ascii=False
    ) if features_list else "No information for this category"


def get_relevant_products(
    category: str,
    features_state: Dict[str, int]
) -> List[dict]:
    """Queries the database for top 5 products that match specific feature criteria.
    IMPORTANT: If you want to use this function, you MUST identify the product category first and then call `get_features_list` to see which features are available for this category. The `feature_name` strings from that function's output are the ONLY valid keys for the `features_state` dictionary. Example usage: get_relevant_products("perfume", {"Value For Money": 1})

    Args:
        category (str): The product category to search within (e.g., "shampoo"). This must be the same category passed to `get_features_list`.
        features_state (dict): A dictionary specifying the desired scores for one or more features.Keys must be `feature_name` strings obtained from `get_features_list`. Values are the target score (e.g., 0 or 1) that the product should aim for on that feature, based on the `value_description` scoring rule provided by `get_features_list`.

    Returns:
        List[dict]: A list of the top 5 matching product dictionaries. Each dictionary contains: `Product Id`: The unique identifier for the product; `Product Title`: The name of the product; `Product Categories`: The category of the product; `Product Brand`: The brand of the product; `Total Reviews`: The total number of reviews for the product; `Total Relevant Reviews`: The total number of reviews for the product that match the feature criteria; `Score`: The score of the product based on the feature criteria. When presenting the recommended products, you must include Total Relevant Reviews (the total number of reviews for the product that match the user's feature criteria) for each product.
    """
    if not (features_state and category):
        return []
    # Get  top_k
    top_k = 5
    cumulative_percentage = 60
    # Build SQL-safe list of features
    feature_list_str = ", ".join([f"'{f}'" for f in features_state.keys()])
    # Build conditional CASE expression
    case_expr = "CASE\n"
    for feature_name, feature_score in features_state.items():
        if feature_name == "top_k":
            continue
        if feature_score == 1:
            case_expr += f"    WHEN feature_name = '{feature_name}' THEN scores\n"
        elif feature_score == 0:
            case_expr += f"    WHEN feature_name = '{feature_name}' THEN (1 - scores)\n"
    case_expr += "END"

    query = f"""
    WITH features_summary AS (
        SELECT 
            parent_asin,
            SUM(CASE WHEN feature_name IN ({feature_list_str}) THEN 1 ELSE 0 END) AS num_features,
            SUM(CASE WHEN feature_name IN ({feature_list_str}) THEN num_reviews ELSE 0 END) AS num_reviews,
            SUM(CASE WHEN feature_name IN ({feature_list_str}) THEN num_ones ELSE 0 END) AS num_ones
        FROM products_scores
        WHERE categories LIKE '%{category}%'
        GROUP BY parent_asin
        HAVING SUM(CASE WHEN feature_name IN ({feature_list_str}) THEN 1 ELSE 0 END) = {len(features_state)}
    ),
    features_with_percentage AS (
        SELECT 
            parent_asin,
            num_reviews,
            num_ones,
            ROUND(num_reviews * 1.0 / SUM(num_reviews) OVER () * 100, 2) AS pct_total_reviews
        FROM features_summary
    ),
    ranked_features AS (
        SELECT
            parent_asin,
            num_reviews,
            num_ones,
            ROUND(
                SUM(pct_total_reviews) OVER (ORDER BY num_reviews DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                2
            ) AS cumulative_pct
        FROM features_with_percentage
    ),
    cumulative_pct_products AS (
        SELECT 
            *
        FROM ranked_features
        WHERE cumulative_pct <= {cumulative_percentage}
    ),
    products_summary AS (
        SELECT 
            p.parent_asin,
            ROUND(AVG({case_expr}), 2) AS score
        FROM products_scores AS p
        INNER JOIN cumulative_pct_products AS c
            ON p.parent_asin = c.parent_asin
        GROUP BY p.parent_asin
    )
    SELECT DISTINCT TOP ({top_k})
        s.parent_asin,
        p.title,
        p.categories, 
        p.brand,
        c.num_reviews,
        c.num_ones,
        s.score
    FROM products_summary AS s
    INNER JOIN products_scores AS p
        ON s.parent_asin = p.parent_asin
    INNER JOIN cumulative_pct_products AS c
        ON s.parent_asin = c.parent_asin
    ORDER BY s.score DESC, c.num_reviews DESC;
    """.strip()
    try:
        resp = DATABASE.run(query)
        resp = eval(str(resp))
        # resp = process_db_response(
        #     str(resp),
        #     max_res_str_len=10000
        # )
        returning_cols = ["Product Id", "Product Title", "Product Categories", "Product Brand", "Total Reviews", "Total Relevant Reviews", "Score"]
        resp_records = []
        for row in resp:
            record = {}
            for col, val in zip(returning_cols, row):
                record[col] = val
            resp_records.append(record)
        return resp_records
    except Exception as e:
        print(e)
        return []


def get_product_details(
    product_id: str,
    features_state: Optional[Dict[str, int]] = None
) -> dict:
    """
    Retrieves detailed information for a specific product from the database.

    This function find a product matching the provided `product_id`. It then returns the
    text-based details, description, and features associated with that product. This is useful for
    getting more in-depth information after identifying a product of interest from the
    `get_relevant_products` function. If `features_state` is provided, the function will also retrieve a small set of the most helpful reviews that specifically mention or relate to the features and scores specified in `features_state`.

    Args:
        product_id (str): The unique identifier for the product (parent_asin).
        features_state (dict): A dictionary specifying the desired scores for one or more features. Keys must be `feature_name` strings obtained from `get_features_list`. Values are the target score (e.g., 0 or 1) that the product should aim for on that feature, based on the `value_description` scoring rule provided by `get_features_list`.

    Returns:
        dict: A dictionary containing the requested product information with the keys:
              "Product Details", "Product Description", "Product Features", and optionally
              "Relevant Reviews". Returns an empty dictionary if the product_id is not found or if an
              error occurs during the database query.
    """
    if not product_id:
        return {}


    product_query = f"""
    SELECT TOP (1)
        details,
        description,
        features
    FROM products_scores
    WHERE parent_asin = '{product_id}'
    """.strip()

    review_query = ""
    if features_state:
        features_conditions = " OR ".join([
            f"(feature_name = '{f}' AND score = {v})"
            for f, v in features_state.items()
        ])
        review_query = f"""
        SELECT DISTINCT TOP (5)
            title,
            text,
            helpful_vote,
            rating
        FROM reviews_scores
        WHERE parent_asin = '{product_id}'
        AND ({features_conditions})
        ORDER BY rating DESC, helpful_vote DESC
        """

    try:
        details_dict = {}

        product_resp = DATABASE.run(product_query)
        # Assuming process_db_response cleans and formats the raw DB output
        processed_product_resp = eval(str(product_resp))
        if processed_product_resp:
            details_dict = {
                "Product Details": processed_product_resp[0][0],
                "Product Description": processed_product_resp[0][1],
                "Product Features": processed_product_resp[0][2]
            }

        if review_query:
            review_resp = DATABASE.run(review_query)
            processed_review_resp = eval(str(review_resp))
            if processed_review_resp:
                details_dict["Relevant Reviews"] = []
                cols = ["Review Title", "Review Text", "Helpful Vote", "Rating"]
                for row in processed_review_resp:
                    record = {}
                    for col, val in zip(cols, row):
                        record[col] = val
                    details_dict["Relevant Reviews"].append(record)
        return details_dict

    except Exception as e:
        print(f"An error occurred while fetching product details: {e}")
        return {}


def get_topic(parsed_json: dict) -> str:
    return parsed_json.get("topic", "general")


def get_general_messages(state: MessagesState) -> List[AnyMessage]:
    general_messages: List[AnyMessage] = []
    for i, message in enumerate(state["messages"]):
        if message.type == "system":
            general_messages.append(copy.deepcopy(message))
        elif message.type == "human":
            if i > 0 and state["messages"][i-1].type == "ai":
                general_messages.append(copy.deepcopy(state["messages"][i-1]))
            general_messages.append(copy.deepcopy(message))
    return general_messages


def get_categories_list() -> List[str]:
    """Get the available categories list.

    Returns:
        List[str]: The categories list.
    """
    return list(CATEGORY_TO_FEATURES.keys())


def get_recsys_messages(state: MessagesState) -> List[AnyMessage]:
    system_message = SystemMessage(content=f"You are an intelligent Product Recommendation Assistant specialized in matching users with products based on their desired features. Your primary goal is to identify a user's target product category and the specific feature requirements within that category, and then use the available tools to retrieve the best matches. The currently supported product categories for feature analysis are: {get_categories_list()}. If a user requests a product category that is not in this supported list, you must inform them that no feature data is available for that product type. When presenting the recommended products, you must include the Total Relevant Reviews (the total number of reviews for the product that match the user's feature criteria, which must be formatted as total_relevant_reviews out of total_reviews, e.g., 90 out of 108) and the Score (the score of the product based on the user's feature criteria, which must be formatted as score/max_score, e.g., 0.8/1.0) for each product. Furthermore, when providing detailed information about a specific product, including user feedback, each review must be structured as: Review Title (rating out of 5.0, num helpful vote): Review Text.")
    return [system_message] + [copy.deepcopy(message) for message in state["messages"]]


def postprocess_message(message: AnyMessage) -> List[AnyMessage]:
    return [message]


BUILDER = StateGraph(MessagesState)

TOOLS = [
    get_features_list,
    get_relevant_products,
    get_product_details,
]


ROUTER_CHAIN = (
    format_router_prompt
    | LLM
    | StrOutputParser()
    | parse_from_json
    | get_topic
)

GENERAL_ASSISTANT = RunnablePassthrough.assign(
    messages=get_general_messages
    | LLM.bind(stream=True)
    | postprocess_message
)

RECSYS_ASSISTANT = RunnablePassthrough.assign(
    messages=get_recsys_messages
    | LLM.bind_tools(TOOLS).bind(stream=True)
    | postprocess_message
)

# Define the nodes
# builder.add_node("router", router_chain)
BUILDER.add_node("general_assistant", GENERAL_ASSISTANT)
BUILDER.add_node("recsys_assistant", RECSYS_ASSISTANT)
BUILDER.add_node("tools", ToolNode(TOOLS))

# Define the edges
BUILDER.add_conditional_edges(
    START,
    ROUTER_CHAIN,
    {
        "general": "general_assistant",
        "recsys": "recsys_assistant"
    }
)
BUILDER.add_conditional_edges(
    "recsys_assistant",
    tools_condition,
)
BUILDER.add_edge("tools", "recsys_assistant")
BUILDER.add_edge("general_assistant", END)

# Build the graph
GRAPH = BUILDER.compile()


# def get_streaming_response(messages: List[dict]) -> Generator:
#     input_state = cast(MessagesState, {"messages": [convert_dict_to_message(message) for message in messages]})
#     output_state = copy.deepcopy(input_state)
#     previous_metadata = None
#     current_chunk: Any | None = None
#     if input_state["messages"][-1].type == "human":
#         for chunk_msg, metadata in GRAPH.stream(input_state, stream_mode="messages"):
#             node = metadata.get("langgraph_node") if isinstance(metadata, dict) else None        
#             if node == "__start__":
#                 continue
#             if node == "tools":
#                 continue
#             if node == "recsys_assistant" and getattr(chunk_msg, "tool_calls", None):
#                 continue
#             yield getattr(chunk_msg, "content", chunk_msg)
#     else:
#         step_size = 3
#         response = "Sorry, I didn't understand your question. Please try again."
#         for i in range(0, len(response), step_size):
#             yield response[:i+step_size]
#             time.sleep(0.2)


def get_streaming_response(messages: List[AnyMessage]) -> Generator:
    input_state = {"messages": messages}
    if input_state["messages"][-1].type == "human":
        for chunk_msg, metadata in GRAPH.stream(input_state, stream_mode="messages"):
            yield chunk_msg, metadata
    else:
        step_size = 3
        response = "Sorry, I didn't understand your question. Please try again."
        for i in range(0, len(response), step_size):
            yield AIMessageChunk(content=response[:i+step_size]), {}
            time.sleep(0.2)


