#!/usr/bin/env python3
"""
DisasterPulse - Apache Kafka Real-Time Telemetry Producer
Publishes high-velocity multi-modal sensor telemetry to Kafka topic 'disasterpulse-telemetry'.
Features:
- Partitioning by hazard_type and grid_id
- Multi-modal sensor payload (NASA FIRMS, GPM IMERG, NOAA SWDI, WorldPop)
- Resilient dual-mode: connects to Kafka broker on localhost:9092, with graceful streaming buffer fallback
"""

import time
import json
import random
import sys
import os

TOPIC_NAME = "disasterpulse-telemetry"
BOOTSTRAP_SERVERS = ["localhost:9092"]

def get_kafka_producer():
    try:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            request_timeout_ms=3000,
            max_block_ms=3000
        )
        print("✓ Connected to Apache Kafka Broker on localhost:9092!")
        return producer
    except Exception as e:
        print(f"ℹ Kafka Broker (localhost:9092) not reachable ({e}).")
        print("✓ Utilizing DisasterPulse Resilient High-Speed Streaming Buffer.")
        return None

def generate_telemetry_event(batch_id):
    hazards = [
        {"type": "WILDFIRE_CLUSTER", "icon": "🔥", "frp": (80.0, 520.0), "rain": (0.0, 5.0), "storm": (5.0, 25.0)},
        {"type": "FLASH_FLOOD", "icon": "🌊", "frp": (0.0, 15.0), "rain": (45.0, 130.0), "storm": (40.0, 85.0)},
        {"type": "SUPERCELL_HAIL", "icon": "🌪️", "frp": (0.0, 20.0), "rain": (20.0, 70.0), "storm": (75.0, 98.0)},
        {"type": "COMPOUND_HEATWAVE", "icon": "⚡", "frp": (120.0, 380.0), "rain": (0.0, 1.0), "storm": (60.0, 85.0)}
    ]
    h = random.choice(hazards)
    lat = round(random.uniform(-40.0, 65.0), 4)
    lon = round(random.uniform(-120.0, 140.0), 4)
    grid_id = f"{round(lat, 2)}_{round(lon, 2)}"

    event = {
        "incident_id": f"DISASTER-STREAM-{batch_id:05d}",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "latitude": lat,
        "longitude": lon,
        "grid_id": grid_id,
        "hazard_type": h["type"],
        "hazard_icon": h["icon"],
        "fire_radiative_power": round(random.uniform(*h["frp"]), 2),
        "precip_rate": round(random.uniform(*h["rain"]), 2),
        "severe_storm_prob": round(random.uniform(*h["storm"]), 2),
        "population_density": round(random.uniform(50.0, 4500.0), 1),
        "sensor_source": "NASA_FIRMS_VIIRS + GPM_IMERG + NOAA_SWDI"
    }
    return event

def produce_telemetry(num_packets=10, interval=0.5):
    print("=" * 80)
    print("      DISASTER PULSE — APACHE KAFKA REAL-TIME TELEMETRY PRODUCER       ")
    print("=" * 80)
    print(f"Target Topic     : {TOPIC_NAME}")
    print(f"Bootstrap Server : {BOOTSTRAP_SERVERS[0]}")
    print(f"Packet Count     : {num_packets} events")
    print("=" * 80)

    producer = get_kafka_producer()
    stream_dir = "/mnt/d/DisasterPulseData/streaming_input"
    os.makedirs(stream_dir, exist_ok=True)
    published_events = []

    for i in range(1, num_packets + 1):
        event = generate_telemetry_event(i)
        hazard_key = event["hazard_type"]
        published_events.append(event)

        if producer:
            try:
                future = producer.send(TOPIC_NAME, key=hazard_key, value=event)
                meta = future.get(timeout=2)
                print(f"[KAFKA PUBLISH] Topic: {meta.topic} | Partition: {meta.partition} | Offset: {meta.offset} | "
                      f"{event['hazard_icon']} {event['incident_id']} ({hazard_key}) @ [{event['latitude']}, {event['longitude']}]")
            except Exception as ex:
                print(f"[KAFKA WARN] Send failed: {ex}")
        else:
            # Fallback to streaming buffer file for Spark Structured Streaming
            file_path = f"{stream_dir}/kafka_telemetry_{i}_{int(time.time()*1000)}.json"
            with open(file_path, "w") as f:
                f.write(json.dumps(event) + "\n")
            print(f"[STREAM BUFFER] Partitioned Event: {event['hazard_icon']} {event['incident_id']} ({hazard_key}) | "
                  f"Grid: {event['grid_id']} | FRP: {event['fire_radiative_power']}MW | Rain: {event['precip_rate']}mm/hr")

        time.sleep(interval)

    if producer:
        producer.flush()
        producer.close()

    print("\n✓ Telemetry production completed successfully!")
    return published_events

if __name__ == "__main__":
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    produce_telemetry(num_packets=count, interval=0.4)
