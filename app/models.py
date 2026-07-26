from pydantic import BaseModel

class OrderCreate(BaseModel):
    customer_name: str
    product_name: str
    status: str = "pending"

class OrderStatusUpdate(BaseModel):
    status: str