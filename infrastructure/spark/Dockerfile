FROM bitnamilegacy/spark:3.5.3

USER root
WORKDIR /opt/bitnami/spark/work-dir

# Install python3 and pip if needed for PySpark bindings customization
RUN apt-get update && apt-get install -y python3 python3-pip

# Add any additional jars manually if needed, but we rely on build.sbt assembly or --packages
# Ideally in a prod env we would COPY the fat jar here.
# For dev, we will mount the source and submit from the container.
