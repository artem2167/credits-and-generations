from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, StrictBool, StringConstraints

MAX_PAYMENT = 2**63 - 1


def normalize_id(value):
    # JSON integers and their string representations identify the same entity.
    if type(value) is int:
        value = str(value)
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError('identifier must be a nonempty string or integer')
    if any(ord(ch) < 32 or ord(ch) == 127 or 0xD800 <= ord(ch) <= 0xDFFF for ch in value):
        raise ValueError('identifier contains invalid characters')
    return value


Identifier = Annotated[str, StringConstraints(min_length=1, max_length=128), BeforeValidator(normalize_id)]
Status = Literal['pending', 'done', 'failed']


class Input(BaseModel):
    model_config = ConfigDict(extra='forbid')


class Topup(Input):
    user_id: Identifier
    payment_id: Identifier
    amount: Annotated[int, Field(strict=True, gt=0, le=MAX_PAYMENT)]


class CreateGeneration(Input):
    user_id: Identifier


class Complete(Input):
    ok: StrictBool


class PaymentReceipt(BaseModel):
    user_id: str
    payment_id: str
    amount: int


class Generation(BaseModel):
    id: UUID
    user_id: str
    status: Status
    cost: int
    created_at: datetime
    completed_at: datetime | None


class Operation(BaseModel):
    id: int
    kind: Literal['topup', 'debit', 'refund']
    amount: int
    payment_id: str | None
    generation_id: UUID | None
    created_at: datetime


class Balance(BaseModel):
    user_id: str
    balance: int
    operations: list[Operation]
