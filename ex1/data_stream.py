from abc import ABC, abstractmethod
from typing import Any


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


if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===\n")
    print("Initialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()
    print("\nRegistering Numeric Processor\n")
    stream.register_processor(NumericProcessor())
    print(
            "Send first batch of data on stream:"
            "  [’Hello world’, [3.14, -1, 2.71],"
            "[{’log_level’: ’WARNING’, ’log_message’: ’Telnet access!"
            "Use ssh instead’}, {’log_level’: ’INFO’, ’log_message’: ’User wil"
            "is connected’}], 42, [’Hi’, ’five’]]"
            )
    batch = [
            "Hello world",
            [3.14, -1, 2.71],
            [
                {"log_level": "WARNING",
                 "log_message": "Telnet access!Use ssh instead"},
                {"log_level": "INFO",
                 "log_message": "User wilis connected"}
                ],
            42,
            ["Hi", "five"]
            ]
    stream.process_stream(batch)
    stream.register_processor(TextProcessor())
    stream.register_processor(LogProcessor())
    stream.print_processors_stats()
    print("\nRegistering other data processors")
    print("Send the same batch again")
    stream.process_stream(batch)
    stream.print_processors_stats()
    print(
            "\nConsume some elements from the data "
            "processors: Numeric 3, Text 2, Log 1")
    num = stream._processors[0]
    text = stream._processors[1]
    logs = stream._processors[2]
    for _ in range(3):
        num.output()
    for _ in range(2):
        text.output()
    logs.output()
    stream.print_processors_stats()
