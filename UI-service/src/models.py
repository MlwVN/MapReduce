from pydantic import BaseModel


class LoginRequest(BaseModel):
    username: str
    password: str


class JobRequest(BaseModel):
    input_file: str
    mapper: str
    reducer: str