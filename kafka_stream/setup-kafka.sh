docker compose up -d

docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic worldcup-events \
  --partitions 3 \
  --replication-factor 1