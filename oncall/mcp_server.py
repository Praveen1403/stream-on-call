"""The read-only tools over MCP (stdio): uv run python -m oncall.mcp_server. No logic here."""
from mcp.server import MCPServer

from oncall import tools

server = MCPServer("stream-on-call", instructions="Read-only tools for a Kafka and Flink stack. " + tools.NOTE)
for tool in tools.ALL:
    server.add_tool(tool)

if __name__ == "__main__":
    server.run()
