import streamlit as st

from typing import Optional

from langchain_core.messages import (
    BaseMessage, AIMessageChunk, AIMessage, HumanMessage
)
from langchain_core.messages.utils import message_chunk_to_message

from pipeline_end2end import get_streaming_response

# App title
st.set_page_config(page_title="Beauty Product Recommendation Chatbot")

# Hugging Face Credentials
with st.sidebar:
    st.title('Beauty Product Recommendation Chatbot')
    #st.markdown('📖 Trợ lý ảo hỗ trợ hỏi đáp thông tin lĩnh vực quốc phòng')
    st.markdown('📖 Chatbot for beauty product recommendation')
    st.markdown('⚠️: While efforts have been made to mitigate this, the chatbot may still respond to unsafe questions.')
    
# Store LLM generated responses
if "messages" not in st.session_state.keys():
    st.session_state.messages = [
        AIMessage(content="Hello how can I help you today?")
    ]
if "display_messages" not in st.session_state.keys():
    st.session_state.display_messages = [
        AIMessage(content="Hello how can I help you today?")
    ]

# Display chat messages
for message in st.session_state.display_messages:
    with st.chat_message(message.type.upper()):
        st.write(message.content)


# Clear chat dialogue
def clear_chat_history():
    st.session_state.messages = [AIMessage(content="Hello how can I help you today?")]
    st.session_state.display_messages = [AIMessage(content="Hello how can I help you today?")]

st.sidebar.button('Clear Chat History', on_click=clear_chat_history)


# User-provided prompt
user_message = st.chat_input()
if user_message:
    st.session_state.messages.append(HumanMessage(content=user_message))
    st.session_state.display_messages.append(HumanMessage(content=user_message))
    with st.chat_message("HUMAN"):
        st.write(user_message)

# Generate a new response if last message is not from assistant
if st.session_state.messages[-1].type == "human":
    with st.chat_message("AI"):
        message_placeholder = st.empty()
        response = get_streaming_response(
            st.session_state.messages
        )

        print("\n\n" + "=" * 20)
        print(st.session_state.messages)

        previous_metadata = None
        merged_chunk: Optional[BaseMessage] = None
        for chunk, metadata in response:
            node = metadata.get("langgraph_node") if isinstance(metadata, dict) else None        
            if node == "__start__":
                continue
            if previous_metadata is not None and previous_metadata["langgraph_step"] != metadata["langgraph_step"] and merged_chunk is not None:
                st.session_state.messages.append(
                    message_chunk_to_message(merged_chunk)
                )
                merged_chunk = None
            if merged_chunk is None:
                merged_chunk = chunk
            else:
                merged_chunk += chunk
            if merged_chunk is not None and isinstance(merged_chunk, AIMessageChunk):
                message_placeholder.markdown(merged_chunk.content)
            previous_metadata = metadata

        if merged_chunk is not None:
            st.session_state.messages.append(
                message_chunk_to_message(merged_chunk)
            )
            if isinstance(merged_chunk, AIMessageChunk):
                st.session_state.display_messages.append(
                    message_chunk_to_message(merged_chunk)
                )
