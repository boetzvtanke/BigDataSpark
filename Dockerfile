FROM apache/spark:3.5.5-python3
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar /opt/postgresql.jar
