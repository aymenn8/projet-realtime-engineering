import json,time
from kafka import KafkaProducer
p=KafkaProducer(bootstrap_servers="localhost:9092",value_serializer=lambda v: json.dumps(v).encode())
for i in range(200):
  p.send("ecommerce-events",{"user_id":1,"event":"click","product_id":i%20,"timestamp":time.time()})
  time.sleep(0.01)
