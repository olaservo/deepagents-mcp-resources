"""The experiments' turn tagging counts only the main agent's model calls."""

from __future__ import annotations

import pytest
from deepagents import create_deep_agent
from langchain_core.messages import AIMessage

from experiments.live import TurnTagger
from experiments.scripted import ScriptedModel
from mcp_resources_backend import WireLog

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


async def test_a_subagent_does_not_move_the_turn() -> None:
    task = {"description": "say hi", "subagent_type": "general-purpose"}
    messages = iter(
        [
            AIMessage(content="", tool_calls=[{"name": "task", "args": task, "id": "t1"}]),
            AIMessage(content="hi from the subagent"),
            AIMessage(content="done"),
        ]
    )
    tagger = TurnTagger([WireLog()])
    agent = create_deep_agent(model=ScriptedModel(messages=messages))
    result = await agent.ainvoke({"messages": [{"role": "user", "content": "go"}]}, config={"callbacks": [tagger]})
    main_turns = [m for m in result["messages"] if isinstance(m, AIMessage)]
    assert tagger.turn == len(main_turns) == 2
