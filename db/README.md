DB: User / System information DB for the data processing system.
API:
    - Written in FastAPI. Documentation for API specs are kept in the /docs path; see "Running in Development" for more info.
Backend:
    - Currently using SQLite to start; Postgres once we hit issues. 

Contains information On:
 - Users (Name, Company)
 - Systems (Location, readable name, etc)
 - Notifications (Which Users work on What Systems, whether notifications are enabled, etc)
 

# Running in Development
The compose file in this directory assumess it's being run in test mode.
Run ```docker compose up --build -d```, then go to https://localhost:80/docs to see API specification. 
To run tests: run ``` docker exec -t db_api uv run pytest ``` after composing up. 