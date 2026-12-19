"""Run with PYTHONPATH=sdk/python python examples/mini-swe-adapter/adapter.py."""

import json
import os

from evohelix_sdk import EvoHelixAgentServer, ExecutionContext, HTTPError, SandboxError


def invoke(ctx: ExecutionContext) -> dict:
    config = ctx.config_payload
    messages = []
    system = config.get("system")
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
    schemas = list(config.get("tool_schemas") or [])
    if ctx.sandbox is not None and not any(t["function"]["name"] == "run_shell" for t in schemas):
        schemas.append({"type": "function", "function": {
            "name": "run_shell",
            "description": "Execute a shell command in the isolated workspace sandbox.",
            "parameters": {"type": "object", "properties": {"command": {"type": "string"}},
                           "required": ["command"]},
        }})

    for _ in range(ctx.budget.get("max_turns") or 8):
        completion = ctx.chat_completions(messages, temperature=config.get("temperature"),
                                          max_tokens=config.get("max_tokens"), tools=schemas or None)
        answer = completion["choices"][0]["message"]
        messages.append(answer)
        if not answer.get("tool_calls"):
            return ctx.build_response(output=answer.get("content") or "", messages=messages)
        for call in answer["tool_calls"]:
            function = call["function"]
            name = function["name"]
            raw_args = function.get("arguments") or "{}"
            args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
            if name == "run_shell" and ctx.sandbox is not None:
                try:
                    result = ctx.sandbox.execute(args["command"], timeout=config.get("command_timeout"))
                    content = json.dumps(result, ensure_ascii=False)
                except SandboxError as exc:
                    content = str(exc)
            else:
                try:
                    body = ctx.tool_client.call(name, args)["body"]
                except HTTPError as exc:
                    body = {"status": exc.status, "error": exc.body}
                content = json.dumps(body, ensure_ascii=False)
            messages.append({"role": "tool", "tool_call_id": call["id"], "content": content})
    return ctx.build_response(status="error", error="max_turns exceeded", messages=messages,
                              loop_detected=True)


if __name__ == "__main__":
    EvoHelixAgentServer(
        invoke, host=os.getenv("HOST", "0.0.0.0"), port=int(os.getenv("PORT", "8082")),
        online_llm_base_url=os.getenv("ONLINE_LLM_BASE_URL", ""),
        online_api_key=(os.getenv("ONLINE_LLM_API_KEY")
                        or os.getenv(os.getenv("ONLINE_LLM_API_KEY_ENV", ""), "")),
        online_tool_proxy_url=os.getenv("REPLAY_PROXY_URL", ""),
    ).serve()
