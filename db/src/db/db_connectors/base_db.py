# BaseDB object.
# We're starting with SQLite, since it ships with python and i've used it
# routinely.

# We'll eventually swap to mongo or Postgres.
# The class here becomes our base structure to allow the others to bind to it.

from db.models import SystemSchema, UserSchema


class base_db:
    db_name: str = "base_db"

    async def get_user(self, id: int) -> UserSchema | None:
        raise NotImplementedError(f"{self.db_name}: Base Method get_user called!")

    async def set_user(self, user: UserSchema) -> bool:
        raise NotImplementedError(f"{self.db_name}: Base Method set_user called!")

    async def get_system(self, id: str) -> SystemSchema | None:
        raise NotImplementedError(f"{self.db_name} Base Method get_system called!")

    async def set_system(self, sys: SystemSchema) -> bool:
        raise NotImplementedError(f"{self.db_name} Base method set_system called!")

    async def get_system_engineers(self, sys: SystemSchema) -> list[UserSchema] | None:
        raise NotImplementedError(f"{self.db_name} systemWorksOn not Implemented!")
