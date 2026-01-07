# Makefile for Operation Dark Water

.PHONY: up down build clean ingest analyze

# Start Infrastructure
up:
	@echo "Starting Infrastructure..."
	docker-compose -f infrastructure/docker-compose.yml up -d
	@echo "Spark Master: http://localhost:8080"
	@echo "MinIO Console: http://localhost:9001 (User/Pass: minioadmin)"

# Stop Infrastructure
down:
	docker-compose -f infrastructure/docker-compose.yml down

# Build Scala Project (requires sbt installed locally)
build:
	sbt clean assembly

# Submit Ingestion Job
ingest:
	docker exec -it darkwater-spark-master spark-submit \
		--class com.darkwater.ingest.AisIngestion \
		--master spark://spark-master:7077 \
		/opt/bitnami/spark/work-dir/target/scala-2.12/OperationDarkWater-assembly-0.1.0.jar

# Submit Analysis Job (Gap + Rendezvous)
analyze:
	docker exec -it darkwater-spark-master spark-submit \
		--class com.darkwater.analysis.GapDetector \
		--master spark://spark-master:7077 \
		/opt/bitnami/spark/work-dir/target/scala-2.12/OperationDarkWater-assembly-0.1.0.jar
	
	docker exec -it darkwater-spark-master spark-submit \
		--class com.darkwater.analysis.RendezvousFinder \
		--master spark://spark-master:7077 \
		/opt/bitnami/spark/work-dir/target/scala-2.12/OperationDarkWater-assembly-0.1.0.jar

# Clean build artifacts
clean:
	sbt clean
