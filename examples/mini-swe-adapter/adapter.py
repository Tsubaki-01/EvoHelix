"""Run with PYTHONPATH=sdk/python python examples/mini-swe-adapter/adapter.py."""

import json
import os

from evohelix_sdk import EvoHelixAgentServer, ExecutionContext


def invoke(ctx: ExecutionContext) -> dict:
    config = ctx.config_payload
    messages = []
    system = config.get("system") or config.get("system_prompt")
    if system:
        messages.append({"role": "system", "content": system})
    messages.extend(ctx.prefix_history)
    messages.append({"role": "user", "content": ctx.input})

    observations = []
    for tool in ctx.tools + config.get("replay_tools", []):
        result = ctx.tool_client.call(tool["name"], tool.get("args", {}))
        observations.append({"tool": tool["name"], "result": result["body"]})

    if ctx.sandbox:
        for command in config.get("commands", []):
            result = ctx.sandbox.execute(command, timeout=config.get("command_timeout"))
            observations.append({"command": command, "result": result})

    if observations:
        messages.append({
            "role": "user",
            "content": "Workspace observations:\n" + json.dumps(observations, ensure_ascii=False),
        })
    completion = ctx.chat_completions(
        messages,
        temperature=config.get("temperature"),
        max_tokens=config.get("max_tokens"),
    )
    answer = completion["choices"][0]["message"]
    messages.append(answer)
    return ctx.build_response(output=answer["content"], messages=messages)


if __name__ == "__main__":
    EvoHelixAgentServer(
        invoke, host=os.getenv("HOST", "127.0.0.1"), port=int(os.getenv("PORT", "8080"))
    ).serve()
