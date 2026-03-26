from typing import Any, List, Dict, Union, Optional
from abc import ABC, abstractmethod


class DataStream(ABC):
    def __init__(self, stream_id: str) -> None:
        self.stream_id = stream_id

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        pass

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None
                    ) -> List[Any]:
        if not criteria:
            return data_batch
        return [item for item in data_batch if
                criteria.lower() in str(item).lower()]

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        stream_type = "System Events"
        if "Sensor" in type(self).__name__:
            stream_type = "Environmental Data"
        elif "Transaction" in type(self).__name__:
            stream_type = "Financial Data"

        return {
            "id": self.stream_id,
            "type": stream_type
        }


class StreamProcessor:
    def __init__(self) -> None:
        pass

    def run_unified_processing(self,
                               streams: List[DataStream],
                               mixed_data: Dict[str, List[Any]]) -> None:
        print("Batch 1 Results:")

        for stream in streams:
            data = mixed_data.get(stream.stream_id)
            count = len(data)

            if "Sensor" in type(stream).__name__:
                lab = "readings"
                nom = "Sensor"
            elif "Transaction" in type(stream).__name__:
                lab = "operations"
                nom = "Transaction"
            elif "Event" in type(stream).__name__:
                lab = "events"
                nom = "Event"
            else:
                print("Not Found !")

            print(f"- {nom} data: {count} {lab} processed")


class SensorStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)

    def process_batch(self, data_batch: List[Any]) -> str:
        try:
            temp_values = []
            for item in data_batch:
                key, val = item.split(':')
                if key.strip() == "temp":
                    temp_values.append(float(val))

            average = sum(temp_values) / len(temp_values) if temp_values else 0

            return (f"Sensor analysis: {len(data_batch)} readings processed, "
                    f"avg temp: {average}°C")

        except Exception:
            return "Error: While Parsing The Data !"


class TransactionStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)

    def process_batch(self, data_batch: List[Any]) -> str:
        try:
            net_flow = 0
            for item in data_batch:
                key, value = item.split(':')

                if key.strip() == "buy":
                    net_flow += int(value)

                elif key.strip() == "sell":
                    net_flow -= int(value)

            sign = "+" if net_flow >= 0 else ""

            return (f"Transaction analysis: {len(data_batch)} operations, "
                    f"net flow: {sign}{net_flow} units")

        except Exception:
            return "Error: While Parsing The Data !"


class EventStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)

    def process_batch(self, data_batch: List[Any]) -> str:
        try:
            detect = sum(1 for item in data_batch if "error" in item.lower())

            return (
                   f"Event analysis: {len(data_batch)} events,"
                   f"{detect} error detected"
                )
        except Exception:
            return "Error: While Parsing The Data !"


def stream_system() -> None:
    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===\n")

    mixed_data = {
        "SENSOR_001": ["temp:22.5", "humidity:65", "pressure:1013"],
        "TRANS_001": ["buy:100", "sell:150", "buy:75"],
        "EVENT_001": ["login", "error", "logout"]
    }

    print("Initializing Sensor Stream...")
    sensor = SensorStream("SENSOR_001")
    data_sensor = mixed_data['SENSOR_001']
    print(f"Stream ID: {sensor.get_stats()['id']},"
          f" Type: {sensor.get_stats()['type']}")
    print(f"Processing sensor batch: [{', '.join(data_sensor)}]")
    print(sensor.process_batch(data_sensor))

    print("\nInitializing Transaction Stream...")
    transaction = TransactionStream("TRANS_001")
    data_transaction = mixed_data['TRANS_001']
    print(f"Stream ID: {transaction.get_stats()['id']}, "
          f" Type: {transaction.get_stats()['type']}")
    print(f"Processing transaction batch: [{', '.join(data_transaction)}]")
    print(transaction.process_batch(data_transaction))

    print("\nInitializing Event Stream...")
    event = EventStream("EVENT_001")
    data_event = mixed_data['EVENT_001']
    print(f"Stream ID: {event.get_stats()['id']},"
          f" Type: {event.get_stats()['type']}")
    print(f"Processing event batch: [{', '.join(data_event)}]")
    print(event.process_batch(data_event))

    print("\n=== Polymorphic Stream Processing ===")
    print("Processing mixed stream types through unified interface...\n")

    processor = StreamProcessor()
    streams = [sensor, transaction, event]
    processor.run_unified_processing(streams, mixed_data)

    print("\nStream filtering active: High-priority data only")
    sensor_alerts = ["temp:50:critical", "pressure:high", "temp:55:critical"]

    critical_alerts = sensor.filter_data(sensor_alerts, "critical")
    large = transaction.filter_data(data_transaction, "150")

    print(f"Filtered results: {len(critical_alerts)} "
          f"critical sensor alerts, {len(large)} large transaction")

    print("\nAll streams processed successfully. Nexus throughput optimal.")


if __name__ == "__main__":
    try:
        stream_system()
    except Exception as e:
        print(e)
