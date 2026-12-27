"""Optional smoke test for the Twitch CLI mock data server on loopback."""

import http.client
import json
import sys


def main():
    connection = http.client.HTTPConnection("127.0.0.1", 18080, timeout=3)
    try:
        connection.request("GET", "/units/clients")
        response = connection.getresponse()
        if response.status != 200:
            return f"Unexpected mock server HTTP status: {response.status}"
        clients = json.loads(response.read())
        if isinstance(clients, dict):
            clients = clients.get("data", clients.get("clients"))
        if not isinstance(clients, list) or not clients:
            return "Expected at least one mock client."
        print("Twitch CLI mock API reachable on 127.0.0.1:18080. No live API call.")
    except (OSError, http.client.HTTPException, ValueError):
        return "Mock API unavailable. Start it with: twitch mock-api start -p 18080"
    finally:
        connection.close()


if __name__ == "__main__":
    sys.exit(main())
