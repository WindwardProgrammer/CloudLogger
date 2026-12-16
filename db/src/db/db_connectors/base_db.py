# BaseDB object.
# We're starting with SQLite, since it ships with python and i've used it
# routinely.

# We'll eventually swap to mongo or Postgres.
# The class here becomes our base structure to allow the others to bind to it.

from db.models import System, User


class base_db:
    db_name: str = "base_db"

    async def get_user(self, id: int) -> User:
        raise NotImplementedError(f"{self.db_name}: Base Method get_user called!")

    async def set_user(self, user: User) -> bool:
        raise NotImplementedError(f"{self.db_name}: Base Method set_user called!")

    async def get_system(self, id: str) -> System:
        raise NotImplementedError(f"{self.db_name} Base Method get_system called!")

    async def set_system(self, sys: System) -> bool:
        raise NotImplementedError(f"{self.db_name} Base method set_system called!")

    async def get_system_WorksOn(self, sys: System) -> bool:
        raise NotImplementedError(f"{self.db_name} systemWorksOn not Implemented!")
