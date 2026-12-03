from collections import defaultdict
from typing import TYPE_CHECKING, Any

from mex.common.types import Text, TextLanguage

if TYPE_CHECKING:  # pragma: no cover
    from collections.abc import Iterable, Mapping

    from pandas._typing import Dtype
    from pydantic import BaseModel as PydanticBaseModel
    from typing_extensions import TypeForm

    from mex.common.models import AnyExtractedModel, BaseModel
    from mex.common.types import AnyMergedIdentifier


PANDAS_DTYPE_MAP: defaultdict[TypeForm[Any], str] = defaultdict(
    lambda: "string",
    {bool: "bool", float: "Float64", int: "Int64"},
)


def get_dtypes_for_model(model: type[BaseModel]) -> dict[str, Dtype]:
    """Get the basic dtypes per field for a model from the `PANDAS_DTYPE_MAP`.

    Args:
        model: Model class for which to get pandas data types per field alias

    Returns:
        Mapping from field alias to dtype strings
    """
    return {
        f.alias or name: PANDAS_DTYPE_MAP[
            f.annotation if f.annotation is not None else type(None)
        ]
        for name, f in model.model_fields.items()
    }


def collect_related_identifier_counts(
    items: Iterable[AnyExtractedModel],
    relation_field: str,
) -> dict[AnyMergedIdentifier, int]:
    """Collect counts of identifiers referenced by relation fields on a collection."""
    identifier_counts: dict[AnyMergedIdentifier, int] = {}

    for item in items:
        identifier_counts[item.stableTargetId] = len(getattr(item, relation_field, []))

    return identifier_counts


def model_copy_validated[ModelT: PydanticBaseModel](
    model: ModelT, update: Mapping[str, Any]
) -> ModelT:
    """Return a validated copy of a model with some fields updated.

    Unlike `model_copy`, this runs all field and model validators on the result and
    does not rely on assigning to the original, so it also works for frozen models.

    Args:
        model: Model instance to copy
        update: Values to change in the copy, keyed by field name

    Returns:
        New validated instance of the same model class
    """
    # TODO(ND): replace with `BaseModel.model_copy_validated` from future mex-common
    data = {name: getattr(model, name) for name in model.model_fields_set}
    return model.model_validate({**data, **update})


def text_de(value: str | None) -> Text | None:
    """Wrap a value into a German text object, if it is not empty.

    Args:
        value: Raw string value

    Returns:
        German text object or None for empty values
    """
    return Text(value=value, language=TextLanguage.DE) if value else None


def texts_de(values: Iterable[str]) -> list[Text]:
    """Wrap values into German text objects, skipping empty values.

    Args:
        values: Raw string values

    Returns:
        List of German text objects
    """
    return [text for value in values if (text := text_de(value))]


def text_en(value: str | None) -> Text | None:
    """Wrap a value into an English text object, if it is not empty.

    Args:
        value: Raw string value

    Returns:
        English text object or None for empty values
    """
    return Text(value=value, language=TextLanguage.EN) if value else None


def texts_en(values: Iterable[str]) -> list[Text]:
    """Wrap values into English text objects, skipping empty values.

    Args:
        values: Raw string values

    Returns:
        List of English text objects
    """
    return [text for value in values if (text := text_en(value))]
