from db.models import System, User
import pytest
import pytest_asyncio


class TestBaseDB:
    # Mockup

    # @pytest.fixture(scope="session")
    # def db(self):
    #     # your standard setup func.
    #     # anything before yield is run on startup;
    #     # anything after is post run.
    #     # conn = create_connection()  # setup
    #     # yield conn                   # test receives this
    #     # conn.close()

    # @pytest.fixture
    # def db_session(engine):
    #     conn = engine.connect()
    #     transaction = conn.begin()
    #     session = Session(bind=conn)
    #     yield session
    #     session.close()
    #     transaction.rollback()

    @pytest.mark.asyncio
    async def test_get_user(self):
        assert (1 + 1) == 2

    # def test_2(self):
    #     assert (1 + 3) == 2


# class base_db:
#     db_name: str = "base_db"

#     async def get_user(self, id: int) -> User:
#         raise NotImplementedError(f"{self.db_name}: Base Method get_user called!")

#     async def set_user(self, user: User) -> bool:
#         raise NotImplementedError(f"{self.db_name}: Base Method set_user called!")

#     async def get_system(self, id: str) -> System:
#         raise NotImplementedError(f"{self.db_name} Base Method get_system called!")

#     async def set_system(self, sys: System) -> bool:
#         raise NotImplementedError(f"{self.db_name} Base method set_system called!")

#     async def get_system_WorksOn(self, sys: System) -> bool:
#         raise NotImplementedError(f"{self.db_name} systemWorksOn not Implemented!")
