"""Data record factories and validation for the Offline Field Service App.

All records are simple dicts with at minimum 'id', 'name', and 'type' fields.
This keeps the PoC lightweight while providing realistic enterprise data shapes.
"""

from typing import Any, Dict, List

# ---------------------------------------------------------------------------
# Object type constants
# ---------------------------------------------------------------------------
TYPE_ACCOUNT = "Account"
TYPE_WORK_ORDER = "WorkOrder"
TYPE_WORK_ORDER_LINE_ITEM = "WorkOrderLineItem"
TYPE_SERVICE_APPOINTMENT = "ServiceAppointment"

ALL_TYPES: List[str] = [
    TYPE_ACCOUNT,
    TYPE_WORK_ORDER,
    TYPE_WORK_ORDER_LINE_ITEM,
    TYPE_SERVICE_APPOINTMENT,
]

# ---------------------------------------------------------------------------
# Record factories
# ---------------------------------------------------------------------------


def make_account(
    account_id: str = "ACC-001",
    name: str = "Acme Corp",
    **kwargs: Any,
) -> Dict[str, Any]:
    """Create an Account record dict.

    An Account is the top-level entity (root of the dependency hierarchy).
    It has no parent dependencies.
    """
    record: Dict[str, Any] = {
        "id": account_id,
        "name": name,
        "type": TYPE_ACCOUNT,
        "status": "Active",
    }
    record.update(kwargs)
    return record


def make_work_order(
    work_order_id: str = "WO-001",
    name: str = "Repair Generator",
    account_id: str = "ACC-001",
    **kwargs: Any,
) -> Dict[str, Any]:
    """Create a WorkOrder record dict.

    A WorkOrder is a child of an Account (must have a valid account_id).
    """
    record: Dict[str, Any] = {
        "id": work_order_id,
        "name": name,
        "type": TYPE_WORK_ORDER,
        "account_id": account_id,
        "status": "Pending",
        "priority": "Medium",
    }
    record.update(kwargs)
    return record


def make_work_order_line_item(
    item_id: str = "WLI-001",
    name: str = "Replace Oil Filter",
    work_order_id: str = "WO-001",
    **kwargs: Any,
) -> Dict[str, Any]:
    """Create a WorkOrderLineItem record dict.

    A WorkOrderLineItem is a child of a WorkOrder (must have a valid work_order_id).
    """
    record: Dict[str, Any] = {
        "id": item_id,
        "name": name,
        "type": TYPE_WORK_ORDER_LINE_ITEM,
        "work_order_id": work_order_id,
        "quantity": 1,
        "unit_price": 0.0,
    }
    record.update(kwargs)
    return record


def make_service_appointment(
    appt_id: str = "SA-001",
    name: str = "Generator Repair Visit",
    work_order_id: str = "WO-001",
    **kwargs: Any,
) -> Dict[str, Any]:
    """Create a ServiceAppointment record dict.

    A ServiceAppointment is a child of a WorkOrder (must have a valid work_order_id).
    """
    record: Dict[str, Any] = {
        "id": appt_id,
        "name": name,
        "type": TYPE_SERVICE_APPOINTMENT,
        "work_order_id": work_order_id,
        "status": "Scheduled",
        "scheduled_date": None,
        "technician_id": None,
    }
    record.update(kwargs)
    return record


# ---------------------------------------------------------------------------
# Factory lookup (obj_type string -> factory callable)
# ---------------------------------------------------------------------------
RECORD_FACTORIES: Dict[str, Any] = {
    TYPE_ACCOUNT: make_account,
    TYPE_WORK_ORDER: make_work_order,
    TYPE_WORK_ORDER_LINE_ITEM: make_work_order_line_item,
    TYPE_SERVICE_APPOINTMENT: make_service_appointment,
}

# ---------------------------------------------------------------------------
# Foreign key mapping: for each child type, which parent field to check
# ---------------------------------------------------------------------------
FOREIGN_KEY_MAP: Dict[str, str] = {
    TYPE_WORK_ORDER: "account_id",
    TYPE_WORK_ORDER_LINE_ITEM: "work_order_id",
    TYPE_SERVICE_APPOINTMENT: "work_order_id",
}

# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


def validate_record(obj_type: str, record: Dict[str, Any]) -> List[str]:
    """Validate that a record has the required fields for its type.

    Args:
        obj_type: One of the TYPE_* constants.
        record: The record dict to validate.

    Returns:
        A list of error message strings.  An empty list means the record
        is valid.
    """
    errors: List[str] = []

    # --- Common required fields ---
    if "id" not in record or not record.get("id"):
        errors.append("Record must have a non-empty 'id' field.")
    if "name" not in record or not record.get("name"):
        errors.append("Record must have a non-empty 'name' field.")

    # --- Type-specific foreign-key requirements ---
    fk_field = FOREIGN_KEY_MAP.get(obj_type)
    if fk_field and not record.get(fk_field):
        errors.append(
            f"{obj_type} must have a non-empty '{fk_field}' field."
        )

    return errors
