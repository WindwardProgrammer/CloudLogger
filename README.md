# Foreman

Foreman is a monitoring and data acquisition stack for industrial machines, rebuilt to be trivial to scale. Industrial machinery in development requires manual data workups and analysis for each step of testing. production-ready machinery gets shipped to remote locations across state and country lines, making it impossible to monitor a fleet at scale.

Foreman solves both. Centralized data storage allows real-time monitoring anywhere, from remote copper mines in Italy to R&D labs stateside. Graphs backed by [Grafana](https://grafana.com/) make it trivial to analyze system performance, from second-to-second transients to year long trends. 

## Why

This is a proof of concept rewrite of an internal service we run at [Element1,](https://www.e1na.com/). The original service was a monolith, handling everything from data ingestion, to database writes, to user and system creation in it's database. This rewrite breaks each function it's it's own microservice, communicating over Kafka topics. This allows for easier scaling of data ingestion / validation, while making it easier to write new services- such as a daily report generator. See my blog post covering scaling. 

This is a proof of concept; some business logic, such as data collection software running on reformers, are not included by design. 

What you need:
    Docker and docker desktop to run the project locally.
    Terraform and an AWS account if you want to run the terraform script onto the cloud. 

When getting started: Run the `bin\init_secrets.ps1` in `bin` to automatically create the secrets for the project. 
Then, call "docker compose up" from the root directory to scaffold everything.  


    Terraform. (TODO again- WHen seeting up a swarm for testing. )