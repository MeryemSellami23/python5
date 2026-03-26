from abc import ABC, abstractmethod
from typing import Any, List


class DataProcessor(ABC):

    @abstractmethod
    def process(self, data: Any) -> str:
        pass

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    def format_output(self, result: str) -> str:
        return result


class NumericProcessor(DataProcessor):

    def process(self, data: Any) -> str:
        try:
            if not self.validate(data):
                raise ValueError("Invalid numeric data")

            if isinstance(data, int):
                numbers: List[int] = [data]
            else:
                numbers = data

            total: int = sum(numbers)
            count: int = len(numbers)
            avg: float = total / count

            return self.format_output(
                f"Processed {count} numeric values, sum={total}, avg={avg}"
            )

        except Exception as e:
            return f"Error: {e}"

    def validate(self, data: Any) -> bool:
        if isinstance(data, int):
            return True
        if isinstance(data, list):
            return all(isinstance(x, int) for x in data)
        return False


class TextProcessor(DataProcessor):

    def process(self, data: Any) -> str:
        try:
            if not self.validate(data):
                raise ValueError("Invalid text data")

            text: str = data
            length: int = len(text)
            words: int = len(text.split())

            return self.format_output(
                f"Processed text: {length} characters, {words} words"
            )

        except Exception as e:
            return f"Error: {e}"

    def validate(self, data: Any) -> bool:
        return isinstance(data, str)


class LogProcessor(DataProcessor):

    def process(self, data: Any) -> str:
        try:
            if not self.validate(data):
                return "Error: Invalid log data"

            parts = data.split(":", 1)
            level = parts[0].strip().upper()
            message = parts[1].strip()

            return self.format_output(
                f"{level} level detected: {message}"
            )

        except Exception as e:
            return f"Error: {e}"

    def validate(self, data: Any) -> bool:
        if not isinstance(data, str):
            return False

        if ":" not in data:
            return False

        parts = data.split(":", 1)

        if len(parts) < 2 or parts[1].strip() == "":
            return False

        level = parts[0].strip().lower()

        return level in ["error", "info", "warning"]

    def format_output(self, result: str) -> str:
        if "error" in result.lower():
            return f"[ALERT] {result}"
        elif "info" in result.lower():
            return f"[INFO] {result}"
        elif "warning" in result.lower():
            return f"[WARNING] {result}"

        return super().format_output(result)


def main() -> None:
    print("=== CODE NEXUS- DATA PROCESSOR FOUNDATION ===\n")

    print("Initializing Numeric Processor...")
    data_num = [1, 2, 3, 4, 5]
    numbers = NumericProcessor()

    if numbers.validate(data_num):
        print(f"Processing data: {data_num}")
        print("Validation: Numeric data verified")
    print("Output: ", numbers.process(data_num), "\n")

    print("Initializing Text Processor...")
    str_data = "Hello Nexus World"
    mots = TextProcessor()

    if mots.validate(str_data):
        print(f'Processing data: "{str_data}"')
        print("Validation: Text data verified")

    print("Output: ", mots.process(str_data), "\n")

    print("Initializing Log Processor...")
    data_log = "ERROR: Connection timeout"
    log = LogProcessor()

    if log.validate(data_log):
        print(f'Processing data: "{data_log}"')
        print("Validation: Log entry verified")

    print("Output: ", log.process(data_log), "\n")

    print("=== Polymorphic Processing Demo ===")
    print("Processing multiple data types through same interface...")
    processors = [
        (NumericProcessor(), [2, 2, 2]),
        (TextProcessor(), "Mery sellami"),
        (LogProcessor(), "INFO: System ready")
    ]

    for i, (proc, data) in enumerate(processors, start=1):
        print(f"Result {i}:", proc.process(data))

    print("\nFoundation systems online. Nexus ready for advanced streams.")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(e)
