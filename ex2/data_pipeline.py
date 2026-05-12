from abc import ABC, abstractmethod
from typing import Any, Protocol


class DataProcessor(ABC):
    def __init__(self) -> None:
        self._storage: list[str] = []
        self._next_rank: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        if not self._storage:
            raise IndexError("No data available")

        value = self._storage.pop(0)
        rank = self._next_rank
        self._next_rank += 1
        return rank, value


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list):
            return all(isinstance(x, (int, float)) for x in data)
        return False

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")

        if isinstance(data, list):
            for item in data:
                self._storage.append(str(item))
        else:
            self._storage.append(str(data))


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return all(isinstance(x, str) for x in data)
        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError("Improper text data")

        if isinstance(data, list):
            self._storage.extend(data)
        else:
            self._storage.append(data)


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        def is_valid_dict(d: Any) -> bool:
            return (
                isinstance(d, dict)
                and "log_level" in d
                and "log_message" in d
                and isinstance(d["log_level"], str)
                and isinstance(d["log_message"], str)
            )

        if is_valid_dict(data):
            return True
        if isinstance(data, list):
            return all(is_valid_dict(x) for x in data)
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise ValueError("Improper log data")

        def format_log(d: dict[str, str]) -> str:
            return f"{d['log_level']}: {d['log_message']}"

        if isinstance(data, list):
            for item in data:
                self._storage.append(format_log(item))
        else:
            self._storage.append(format_log(data))

class ExportPlugin(Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class DataStream:
    def __init__(self) -> None:
        self._processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self._processors.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for element in stream:
            processed = False
            for proc in self._processors:
                if proc.validate(element):
                    proc.ingest(element)
                    processed = True
                    break
            if not processed:
                print(
                    "DataStream error - Can't process element in "
                    f"stream: {element}"
                    )

    def print_processors_stats(self) -> None:
        print("\n== DataStream statistics ==")
        if not self._processors:
            print("No processor found, no data")
            return
        for proc in self._processors:
            total: int = proc._next_rank + len(proc._storage)
            remaining: int = len(proc._storage)
            name: str = proc.__class__.__name__.replace(
                    "Processor", " Processor"
                    )
            if total != 0:
                print(
                        f"{name}: total {total} items processed, "
                        f"remaining {remaining} on processor"
                        )

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        collected: list[tuple[int, str]] = []
        for proc in self._processors:
            for i in range(nb):
                if proc._storage:
                    collected.append(proc.output())
        plugin.process_output(collected)


class JSONPlugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        print("JSON Output:")
        print("[")

        for i, (rank, value) in enumerate(data):
            print(f'  {{"rank": {rank}, "value": "{value}"}}', end="")

            if i < len(data) - 1:
                print(",")
            else:
                print()

        print("]")


class CSVPLugin:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        values: list[str] = []
        for i, value in data:
            values.append(value)
        print("CSV Output:")
        print(",".join(values), "\n")


if __name__ == "__main__":
    print("=== Code Nexus - Data Pipeline ===\n")
    print("Initialize Data Stream...\n")
    stream = DataStream()
    stream.print_processor_stats()
    print("\nRegistering Processors\n")
    register_processor(NumericProcessor())
    register_processor(TextProcessor())
    register_processor(LogProcessor())
    print(
            "Send first batch of data on stream: "
            "[’Hello world’, [3.14, -1, 2.71], "
            "[{’log_level’: ’WARNING’, ’log_message’:"
            " ’Telnet access! Use ssh instead’}, {’log_level’"
            ": ’INFO’, ’log_message’: ’User wil"
            "is connected’}], 42, [’Hi’, ’five’]]")

