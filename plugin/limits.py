"""Validate recharge quotas independently of KiraAI's generic number input."""
from dataclasses import dataclass


# Exact integer range of the WebUI (JavaScript), not a recharge quota.
MAX_EXACT_INTEGER = 2**53 - 1
FIELDS = (
    ('max_amount', '单笔金额上限', 10),
    ('daily_user_count', '用户每日建单次数', 1),
    ('daily_user_amount', '用户每日建单金额', 10),
    ('daily_group_amount', '全群每日建单金额', 20),
)


class LimitConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Limits:
    max_amount: int | None
    daily_user_count: int | None
    daily_user_amount: int | None
    daily_group_amount: int | None

    @classmethod
    def from_config(cls, config):
        effective = {}
        errors = []
        for key, label, default in FIELDS:
            enabled = config.get(f'{key}_enabled', True)
            value = config.get(key, default)
            if type(enabled) is not bool:
                errors.append(f'「{label}」开关必须是布尔值')
            if type(value) is not int or value <= 0:
                errors.append(f'「{label}」须填写正整数')
            elif value > MAX_EXACT_INTEGER:
                errors.append(f'「{label}」超出 WebUI 可精确保存的整数范围')
            effective[key] = value if enabled is True else None
        if errors:
            raise LimitConfigError('；'.join(errors))
        return cls(**effective)
