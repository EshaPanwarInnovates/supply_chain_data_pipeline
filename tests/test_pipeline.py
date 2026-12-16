from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_required_project_files_exist():
    required = [
        "processing/spark_batch_pipeline.py",
        "processing/stream_processor.py",
        "ingestion/kafka_producer.py",
        "docker-compose.yml",
        "Dockerfile.spark",
        "Dockerfile.app",
        "warehouse/schema/init.sql",
    ]
    for item in required:
        assert (ROOT / item).exists(), f"Missing {item}"


def test_sample_data_files_exist():
    for name in ["products", "orders", "shipments", "inventory", "suppliers", "warehouses"]:
        assert (ROOT / "data" / "sample" / f"{name}.csv").exists()
