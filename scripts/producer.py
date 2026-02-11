import json,time,random
from kafka import KafkaProducer
producer=KafkaProducer(bootstrap_servers="localhost:9092",value_serializer=lambda v: json.dumps(v).encode())
while True:
  producer.send("ecommerce-events",{"user_id":random.randint(1,100),"event":"click","product_id":random.randint(1,500),"timestamp":time.time()})
  time.sleep(0.1)
