"""Run the MCP server on stdio: python -m mcp_server (from the repo root or with PYTHONPATH)."""

from mcp_server.server import build_server

if __name__ == "__main__":
    build_server().run("stdio")
