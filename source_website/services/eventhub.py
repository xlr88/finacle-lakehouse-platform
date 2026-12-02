"""
Event sinks for the streaming tab.

EventHubSink  -> real Azure Event Hubs (Send-only connection string from .env)
LocalJsonlSink -> dry run, writes events to output/stream/*.jsonl (no Azure cost)
"""

import json
from datetime import datetime
from pathlib import Path


class EventHubSink:
    name = "Azure Event Hubs"

    def __init__(self, connection_string: str, eventhub_name: str):
        from azure.eventhub import EventHubProducerClient
        self._client = EventHubProducerClient.from_connection_string(connection_string, eventhub_name=eventhub_name)

    def send(self, events: list):
        from azure.eventhub import EventData
        groups = {}
        for ev in events:
            groups.setdefault(ev.partition_key, []).append(ev)
        for key, evs in groups.items():
            batch = self._client.create_batch(partition_key=key) if key else self._client.create_batch()
            for ev in evs:
                try:
                    batch.add(EventData(ev.body))
                except ValueError:                      # batch full -> send and start a new one
                    self._client.send_batch(batch)
                    batch = self._client.create_batch(partition_key=key) if key else self._client.create_batch()
                    batch.add(EventData(ev.body))
            if len(batch):
                self._client.send_batch(batch)

    def close(self):
        self._client.close()


class LocalJsonlSink:
    name = "Dry run (local .jsonl)"

    def __init__(self, output_dir: Path):
        folder = Path(output_dir) / "stream"
        folder.mkdir(parents=True, exist_ok=True)
        self.path = folder / f"events_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl"
        self._fh = open(self.path, "a", encoding="utf-8")

    def send(self, events: list):
        for ev in events:
            self._fh.write(json.dumps({"partition_key": ev.partition_key, "kind": ev.kind, "body": ev.body}) + "\n")
        self._fh.flush()

    def close(self):
        self._fh.close()
