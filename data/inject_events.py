"""Injecte 4 evenements de test dans Kafka pour illustrer le watermark."""
import json
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

now = datetime.now(timezone.utc)

def ev(tx_id, minutes_late):
    t = now - timedelta(minutes=minutes_late)
    return {"tx_id": tx_id, "type": "P2P", "payer_wallet": "W-10001", "payee_id": "W-10002",
            "device_id": "D-test01", "city": "Lateville", "channel": "APP",
            "status": "COMPLETED", "amount_mad": 100.0,
            "event_time": t.strftime("%Y-%m-%dT%H:%M:%SZ")}

events = [ev("TX-TEST-ONTIME", 0), ev("TX-TEST-LATE-5MIN", 5), ev("TX-TEST-LATE-15MIN", 15)]
p = KafkaProducer(bootstrap_servers="localhost:9092",
                  key_serializer=lambda k: k.encode(),
                  value_serializer=lambda v: json.dumps(v).encode())
for e in events:
    p.send("transactions", key=e["tx_id"], value=e)
    print(e["tx_id"], e["event_time"])
p.flush(); p.close()