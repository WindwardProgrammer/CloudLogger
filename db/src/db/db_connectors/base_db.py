""" BaseDB object.
 We're starting with SQLite, since it ships with python and i've used it
 routinely.

# We'll eventually swap to mongo or Postgres.
# The class here becomes our base structure to allow the others to bind to it.

"""
from db.models import SystemSchema, UserSchema


class base_db:
    db_name: str = "base_db"

    ### Users

    async def get_user(self, id: int) -> UserSchema | None:
        """Get a user by their id. Returns None if the user does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_user called!")

    async def set_user(self, user: UserSchema) -> bool:
        """Set a user. Returns True if the user was added, False otherwise."""
        raise NotImplementedError(f"{self.db_name}: Base Method set_user called!")

    ### Systems

    async def get_system(self, id: str) -> SystemSchema | None:
        """Get a system by its id. Returns None if the system does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_system called!")

    async def set_system(self, sys: SystemSchema) -> bool:
        """Set a system. Returns True if the system was added, False otherwise."""
        raise NotImplementedError(f"{self.db_name}: Base Method set_system called!")

    ### WorksOn (user <-> system relation)

    async def set_works_on(
        self, user_id: int, sys_id: str, notifications_enabled: bool = True
    ) -> bool:
        """Link a user to a system. Returns False if either side does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method set_works_on called!")

    async def get_user_systems(self, user: UserSchema) -> list[SystemSchema] | None:
        """All systems a user works on. None if the user does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_user_systems called!")

    async def get_system_engineers(self, sys: SystemSchema) -> list[UserSchema] | None:
        """All users working on a system. None if the system does not exist."""
        raise NotImplementedError(f"{self.db_name}: Base Method get_system_engineers called!")
