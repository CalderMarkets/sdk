"""Selected v4 receipt vocabulary derived from the public contract DATA.

NotRequired means omission, never an implicit null. Runtime parsers enforce
closed branches and operation-conditional requirements before returning values.
Nested observation definitions convey facts, not new authoring capabilities.
"""
from typing import Literal, NotRequired, TypeAlias, TypedDict, Union
from .common import JSONValue

Response: TypeAlias = JSONValue

class ConnectionResponse(TypedDict):
    account_id: str
    agent_id: NotRequired[Union[str, None]]
    api_endpoint: NotRequired[Union[str, None]]
    contract_version: Literal[4]
    grant_id: NotRequired[Union[str, None]]
    mcp_endpoint: NotRequired[Union[str, None]]
    observed_at: NotRequired[Union[str, None]]
    verified: bool


class ErrorResponse_error_fieldsItem(TypedDict):
    code: Literal['unknown_field', 'invalid_value', 'unsupported_value']
    path: str


class ErrorResponse_error(TypedDict):
    code: Literal['invalid_request', 'unauthorized', 'not_found', 'source_unavailable', 'projection_unavailable', 'outcome_unknown', 'stop_outcome_unknown', 'request_conflict', 'risk_rejected']
    correlation_id: NotRequired[str]
    fields: NotRequired[list['ErrorResponse_error_fieldsItem']]
    message: str
    next_action: NotRequired[Literal['read_same_original', 'reconcile', 'contact_operator', 'correct_request']]


class ErrorResponse(TypedDict):
    error: 'ErrorResponse_error'


class PolicyTimed_market_ref(TypedDict):
    symbol: str


class PolicyTimed(TypedDict):
    direction: Literal['buy']
    interval_seconds: int
    limit_price: str
    market_ref: 'PolicyTimed_market_ref'
    quantity: str
    slice_count: int


class RecoveryAttachment(TypedDict):
    attachment_digest: str
    can_execute: Literal[False]
    can_resend: Literal[False]
    observer_id: str
    receipt_id: str
    risk_release_safe: Literal[False]


class RecoveryCapture(TypedDict):
    can_execute: Literal[False]
    can_resend: Literal[False]
    receipt_id: str
    risk_release_safe: Literal[False]
    state: Literal['captured', 'quarantined']


class RecoveryRead(TypedDict):
    attachment: 'RecoveryAttachment'
    fees_usdc: str
    filled_base: str
    filled_quote: str
    order_state: Literal['pending_create', 'open', 'pending_cancel', 'cancelled', 'partially_filled', 'filled', 'failed']
    venue_trade_ids: list[str]


class RecoveryResponseValueArm1(TypedDict):
    account_id: str
    contract_version: Literal[4]
    operation: Literal['capture']
    references: 'References'
    request_key: str
    result: 'RecoveryCapture'
    risk_release: Literal['not_confirmed']


class RecoveryResponseValueArm2(TypedDict):
    account_id: str
    contract_version: Literal[4]
    operation: Literal['attach']
    references: 'References'
    request_key: str
    result: 'RecoveryAttachment'
    risk_release: Literal['not_confirmed']


class RecoveryResponseValueArm3(TypedDict):
    account_id: str
    contract_version: Literal[4]
    operation: Literal['read']
    references: 'References'
    request_key: str
    result: 'RecoveryRead'
    risk_release: Literal['not_confirmed']


class RecoveryResponseValueArm4(TypedDict):
    account_id: str
    contract_version: Literal[4]
    operation: Literal['stop']
    references: 'References'
    request_key: str
    result: 'RecoveryStop'
    risk_release: Literal['not_confirmed']


RecoveryResponse: TypeAlias = Union['RecoveryResponseValueArm1', 'RecoveryResponseValueArm2', 'RecoveryResponseValueArm3', 'RecoveryResponseValueArm4']


class RecoveryStop(TypedDict):
    can_execute: Literal[False]
    can_resend: Literal[False]
    receipt_id: str
    risk_release_safe: Literal[False]
    stop_requested: Literal[True]


class References(TypedDict):
    action_id: NotRequired[str]
    client_order_id: NotRequired[str]
    emission_id: NotRequired[str]
    execution_id: NotRequired[str]
    ledger_order_id: NotRequired[int]
    mandate_id: NotRequired[str]
    native_execution_id: NotRequired[str]
    parent_strategy_id: NotRequired[str]
    position_id: NotRequired[str]
    receipt_id: NotRequired[str]
    strategy_id: NotRequired[str]
    venue_order_id: NotRequired[Union[str, None]]


class Result_market_making__ChildObservation_prices(TypedDict):
    end: NotRequired[str]
    start: NotRequired[str]
    stop: NotRequired[str]


class Result_market_making__ChildObservation(TypedDict):
    accounting: NotRequired['Result_market_making__ExecutionAccounting']
    action_ids: NotRequired[list[str]]
    budget_quote: NotRequired[str]
    children: NotRequired[list['Result_market_making__ChildObservation']]
    close_reason: NotRequired[Literal['time_limit', 'loss_limit', 'profit_target', 'expired', 'early_stop', 'trailing_stop', 'insufficient_balance', 'failed', 'completed', 'inventory_retained', None]]
    closed_at: NotRequired[Union[str, None]]
    closed_epoch_seconds: NotRequired[Union[Union[int, float], None]]
    created_at: NotRequired[Union[str, None]]
    drain_requested: NotRequired[bool]
    feedback_archived: NotRequired[bool]
    member_key: NotRequired[Union[str, None]]
    native_state: NotRequired['Result_market_making__Worker']
    observed_exits: NotRequired['Result_market_making__ObservedExits']
    opened_epoch_seconds: NotRequired[Union[int, float]]
    orders: NotRequired[list['Result_market_making__ObservedOrder']]
    pending_action: NotRequired[Literal['present', 'not_present', 'not_reported']]
    pending_proposal: NotRequired['Result_market_making__PendingObservation']
    position_effect: NotRequired[Literal['open', 'close']]
    prices: NotRequired['Result_market_making__ChildObservation_prices']
    reconciliation_required: NotRequired[bool]
    references: 'Result_market_making__References'
    retained_snapshot_observed: NotRequired[bool]
    role: NotRequired[Literal['entry', 'exit', 'slice', 'grid', 'position', 'liquidity', 'swap', 'unknown']]
    side: NotRequired[Literal['buy', 'sell']]
    started_entry_count: NotRequired[int]
    state: NotRequired['Result_market_making__Worker']
    stop_requested: NotRequired[bool]
    task_running: NotRequired[bool]
    terminal_receipts_pending: NotRequired[bool]


class Result_market_making__CoordinationValueArm1(TypedDict):
    availability: Literal['reported']
    state: Literal['active', 'stop_requested', 'terminated', 'reconciliation_required', 'budget_blocked', 'authority_blocked', 'waiting_for_swap_support', 'failed']


class Result_market_making__CoordinationValueArm2(TypedDict):
    availability: Literal['not_reported']
    reason: NotRequired[Literal['not_observed']]


class Result_market_making__CoordinationValueArm3(TypedDict):
    availability: Literal['unavailable_state']
    reason: Literal['unrecognized_state']


Result_market_making__Coordination: TypeAlias = Union['Result_market_making__CoordinationValueArm1', 'Result_market_making__CoordinationValueArm2', 'Result_market_making__CoordinationValueArm3']


class Result_market_making__ExecutionAccounting(TypedDict):
    active: NotRequired[bool]
    close_filled_base: NotRequired[str]
    entry_filled_base: NotRequired[str]
    fees_quote: NotRequired[Union[str, Union[int, float], None]]
    pnl_quote: NotRequired[Union[str, Union[int, float], None]]
    remaining_base: NotRequired[str]
    return_reported: NotRequired[Union[str, Union[int, float], None]]
    traded_quote: NotRequired[Union[str, Union[int, float], None]]
    trading: NotRequired[bool]


class Result_market_making__ExecutionObservations(TypedDict):
    accounting: NotRequired['Result_market_making__ExecutionAccounting']
    batch_number: NotRequired[int]
    cancellation_ids: NotRequired[list[str]]
    children: NotRequired[list['Result_market_making__ChildObservation']]
    close_reason: NotRequired[Literal['time_limit', 'loss_limit', 'profit_target', 'expired', 'early_stop', 'trailing_stop', 'insufficient_balance', 'failed', 'completed', 'inventory_retained', None]]
    closed_at: NotRequired[Union[str, None]]
    closed_epoch_seconds: NotRequired[Union[Union[int, float], None]]
    created_at: NotRequired[Union[str, None]]
    cycle_number: NotRequired[int]
    drain_requested: NotRequired[bool]
    entry_ids: NotRequired[list[str]]
    error_count: NotRequired[int]
    execution_scope: NotRequired[Literal['initial_fixed_reference_cycle']]
    exit_ids: NotRequired[list[str]]
    feedback_buffer_count: NotRequired[int]
    grid_ids: NotRequired[list[str]]
    market_data_ready: NotRequired[bool]
    opened_epoch_seconds: NotRequired[Union[int, float]]
    order_intents: NotRequired[list['Result_market_making__OrderIntentObservation']]
    orders: NotRequired[list['Result_market_making__ObservedOrder']]
    pending_action: NotRequired[Literal['present', 'not_present', 'not_reported']]
    pending_proposal: NotRequired['Result_market_making__PendingObservation']
    pending_stop_ids: NotRequired[list[str]]
    position_ids: NotRequired[list[str]]
    reconciliation_required: NotRequired[bool]
    scheduled_count: NotRequired[int]
    started_count: NotRequired[int]
    started_entry_count: NotRequired[int]
    stop_requested: NotRequired[bool]
    task_running: NotRequired[bool]
    terminal_receipts_pending: NotRequired[bool]


class Result_market_making__ObservedExits_trailingArm1(TypedDict):
    activation_fraction: NotRequired[str]
    distance_fraction: NotRequired[str]


class Result_market_making__ObservedExits(TypedDict):
    loss_fraction: NotRequired[Union[str, None]]
    maximum_seconds: NotRequired[Union[int, None]]
    profit_fraction: NotRequired[Union[str, None]]
    trailing: NotRequired[Union['Result_market_making__ObservedExits_trailingArm1', None]]


class Result_market_making__ObservedOrder(TypedDict):
    client_id: str
    fees_quote: NotRequired[str]
    filled_base: NotRequired[str]
    filled_quote: NotRequired[str]
    price: NotRequired[Union[str, None]]
    quantity: NotRequired[str]
    state: NotRequired[Literal['pending_create', 'open', 'pending_cancel', 'cancelled', 'partially_filled', 'filled', 'failed', 'unknown']]
    venue_id: NotRequired[Union[str, None]]


class Result_market_making__OrderIntentObservation(TypedDict):
    client_id: str
    submission_state: Literal['prepared', 'attempted', 'outcome_unknown', 'acknowledged', 'terminal']
    venue_id: Union[str, None]


class Result_market_making__PartialPolicyMarketMaking_market_ref(TypedDict):
    symbol: NotRequired[str]


class Result_market_making__PartialPolicyMarketMaking(TypedDict):
    inventory_base: NotRequired[str]
    market_ref: NotRequired['Result_market_making__PartialPolicyMarketMaking_market_ref']
    price_ceiling: NotRequired[str]
    profit_fraction: NotRequired[str]
    quantity_per_side: NotRequired[str]
    refresh_seconds: NotRequired[int]
    spread_fraction: NotRequired[str]


class Result_market_making__PartialPolicyQuoteCycle_market_ref(TypedDict):
    symbol: NotRequired[str]


class Result_market_making__PartialPolicyQuoteCycle(TypedDict):
    inventory_base: NotRequired[str]
    market_ref: NotRequired['Result_market_making__PartialPolicyQuoteCycle_market_ref']
    price_ceiling: NotRequired[str]
    profit_fraction: NotRequired[str]
    quantity_per_side: NotRequired[str]
    reference_price: NotRequired[str]
    spread_fraction: NotRequired[str]


class Result_market_making__PendingObservationValueArm1(TypedDict):
    availability: Literal['reported']
    proposal: 'Result_market_making__PendingProposal'


class Result_market_making__PendingObservationValueArm2(TypedDict):
    availability: Literal['unreadable_record']


Result_market_making__PendingObservation: TypeAlias = Union['Result_market_making__PendingObservationValueArm1', 'Result_market_making__PendingObservationValueArm2']


class Result_market_making__PendingProposal_cycleArm2_levelsItem(TypedDict):
    direction: Literal['buy', 'sell']
    entry_price: str
    exit_price: str
    key: Literal['buy_0', 'sell_0']


class Result_market_making__PendingProposal_cycleArm2_policyArm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_market_making__PolicyQuoteCycle'


class Result_market_making__PendingProposal_cycleArm2_policyArm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_market_making__PartialPolicyQuoteCycle'


class Result_market_making__PendingProposal_cycleArm2_policyArm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class Result_market_making__PendingProposal_cycleArm2_references(TypedDict):
    strategy_id: str


class Result_market_making__PendingProposal_cycleArm2(TypedDict):
    generation: int
    levels: list['Result_market_making__PendingProposal_cycleArm2_levelsItem']
    policy: Union['Result_market_making__PendingProposal_cycleArm2_policyArm1', 'Result_market_making__PendingProposal_cycleArm2_policyArm2', 'Result_market_making__PendingProposal_cycleArm2_policyArm3']
    references: 'Result_market_making__PendingProposal_cycleArm2_references'


class Result_market_making__PendingProposal_entriesItem(TypedDict):
    limit_price: str
    quote_quantity: str


class Result_market_making__PendingProposal_inventory(TypedDict):
    base: NotRequired[str]
    quote: NotRequired[str]
    short_base: NotRequired[str]
    spot_base: NotRequired[str]


class Result_market_making__PendingProposal_limits(TypedDict):
    inventory_base: NotRequired[str]
    price_ceiling: NotRequired[str]


class Result_market_making__PendingProposal_market_ref(TypedDict):
    symbol: str


class Result_market_making__PendingProposal_policyArm1Arm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_market_making__PolicyQuoteCycle'


class Result_market_making__PendingProposal_policyArm1Arm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_market_making__PartialPolicyQuoteCycle'


class Result_market_making__PendingProposal_policyArm1Arm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class Result_market_making__PendingProposal_precision(TypedDict):
    base_decimals: NotRequired[int]
    quote_decimals: NotRequired[int]


class Result_market_making__PendingProposal_prices(TypedDict):
    entry: NotRequired[str]
    ioc_limit: NotRequired[str]
    limit: NotRequired[str]
    reference: NotRequired[Union[str, None]]


class Result_market_making__PendingProposal_range(TypedDict):
    end: NotRequired[str]
    start: NotRequired[str]
    stop: NotRequired[str]


class Result_market_making__PendingProposal_references(TypedDict):
    emission_id: NotRequired[str]
    entry_batch_id: NotRequired[str]
    entry_native_execution_id: NotRequired[Union[str, None]]
    grid_id: NotRequired[str]
    level_key: NotRequired[Union[str, None]]
    member_key: NotRequired[str]
    original_id: NotRequired[str]
    position_id: NotRequired[str]
    strategy_id: NotRequired[str]


class Result_market_making__PendingProposal_swap_limits(TypedDict):
    base_valuation: NotRequired[str]
    gas_amount: NotRequired[str]
    gas_valuation: NotRequired[str]
    input_amount: NotRequired[str]
    output_amount: NotRequired[str]
    quote_valuation: NotRequired[str]
    slippage_percent: NotRequired[str]


class Result_market_making__PendingProposal_swap_pool(TypedDict):
    address: str
    network: str
    provider: str
    symbol: str


class Result_market_making__PendingProposal_swap(TypedDict):
    direction: NotRequired[Literal['buy', 'sell']]
    limits: NotRequired['Result_market_making__PendingProposal_swap_limits']
    pool: NotRequired['Result_market_making__PendingProposal_swap_pool']
    quantity: NotRequired[str]


class Result_market_making__PendingProposal(TypedDict):
    activation_distances: NotRequired[Union[list[str], None]]
    allocation: NotRequired[Literal['buy', 'sell', 'balanced']]
    authority: Literal['observation_only']
    binding_digest: NotRequired[str]
    created_epoch_seconds: NotRequired[Union[int, float]]
    cycle: NotRequired[Union[None, 'Result_market_making__PendingProposal_cycleArm2']]
    direction: NotRequired[Literal['buy', 'sell']]
    emitted_budget_quote: NotRequired[str]
    entries: NotRequired[list['Result_market_making__PendingProposal_entriesItem']]
    generation: NotRequired[int]
    inventory: NotRequired['Result_market_making__PendingProposal_inventory']
    kind: Literal['position', 'entry_batch', 'grid_emission', 'order', 'position_close', 'batch_close', 'hedge_adjustment', 'liquidity_position', 'inventory_swap', 'liquidity_phase', 'quote_refresh']
    limits: NotRequired['Result_market_making__PendingProposal_limits']
    market_ref: NotRequired['Result_market_making__PendingProposal_market_ref']
    observed_exits: NotRequired['Result_market_making__ObservedExits']
    phase: NotRequired[Literal['open', 'close']]
    placement: NotRequired[Literal['limit', 'post_only', 'market']]
    policy: NotRequired[Union['Result_market_making__PendingProposal_policyArm1Arm1', 'Result_market_making__PendingProposal_policyArm1Arm2', 'Result_market_making__PendingProposal_policyArm1Arm3']]
    position_effect: NotRequired[Literal['open', 'close']]
    precision: NotRequired['Result_market_making__PendingProposal_precision']
    prices: NotRequired['Result_market_making__PendingProposal_prices']
    purpose: NotRequired[Literal['entry', 'close']]
    quantity: NotRequired[str]
    range: NotRequired['Result_market_making__PendingProposal_range']
    references: NotRequired['Result_market_making__PendingProposal_references']
    sequence: NotRequired[int]
    stop_position_ids: NotRequired[list[str]]
    swap: NotRequired['Result_market_making__PendingProposal_swap']


class Result_market_making__PolicyMarketMaking_market_ref(TypedDict):
    symbol: str


class Result_market_making__PolicyMarketMaking(TypedDict):
    inventory_base: str
    market_ref: 'Result_market_making__PolicyMarketMaking_market_ref'
    price_ceiling: str
    profit_fraction: str
    quantity_per_side: str
    refresh_seconds: int
    spread_fraction: str


class Result_market_making__PolicyQuoteCycle_market_ref(TypedDict):
    symbol: str


class Result_market_making__PolicyQuoteCycle(TypedDict):
    inventory_base: str
    market_ref: 'Result_market_making__PolicyQuoteCycle_market_ref'
    price_ceiling: str
    profit_fraction: str
    quantity_per_side: str
    reference_price: str
    spread_fraction: str


class Result_market_making__ProjectionIssue(TypedDict):
    code: Literal['unreadable_record', 'unrecognized_state', 'additional_data_omitted', 'invalid_value', 'source_unavailable']
    path: str


class Result_market_making__References(TypedDict):
    action_id: NotRequired[str]
    client_order_id: NotRequired[str]
    emission_id: NotRequired[str]
    execution_id: NotRequired[str]
    ledger_order_id: NotRequired[int]
    mandate_id: NotRequired[str]
    native_execution_id: NotRequired[str]
    parent_strategy_id: NotRequired[str]
    position_id: NotRequired[str]
    receipt_id: NotRequired[str]
    strategy_id: NotRequired[str]
    venue_order_id: NotRequired[Union[str, None]]


class Result_market_making__Settlement(TypedDict):
    evidence: NotRequired[Literal['pre_creation_failure', 'reconciled_history', 'actual_release_witness', 'not_reported']]
    exposure: Literal['not_established']
    risk_release: Literal['confirmed', 'not_confirmed', 'not_reported']


class Result_market_making__StopReceipt(TypedDict):
    acknowledgement: Literal['requested', 'uncertain', 'not_reported', 'already_closed_observed']
    attempted_child_count: NotRequired[int]
    exposure: Literal['not_established']
    risk_release: Literal['confirmed', 'not_confirmed', 'not_reported']


class Result_market_making__Submission(TypedDict):
    next_action: NotRequired[Literal['read_same_original', 'reconcile', 'contact_operator']]
    receipt: NotRequired[Literal['creation_acknowledged', 'not_started', 'outcome_unknown', 'unavailable']]
    state: Literal['pending', 'claimed', 'dispatching', 'outcome_unknown', 'acknowledged', 'failed']


class Result_market_making__WorkerValueArm1(TypedDict):
    availability: Literal['reported']
    state: Literal['active', 'stop_requested', 'reconciliation_required', 'authority_or_market_blocked', 'creation_uncertain', 'waiting_for_swap_support', 'waiting_for_admission', 'completed', 'created', 'starting', 'shutting_down', 'terminated', 'awaiting_cycle_admission']


class Result_market_making__WorkerValueArm2(TypedDict):
    availability: Literal['not_reported']
    reason: NotRequired[Literal['not_observed']]


class Result_market_making__WorkerValueArm3(TypedDict):
    availability: Literal['unavailable_state']
    reason: Literal['unrecognized_state']


Result_market_making__Worker: TypeAlias = Union['Result_market_making__WorkerValueArm1', 'Result_market_making__WorkerValueArm2', 'Result_market_making__WorkerValueArm3']


class Result_ordinary_order__ChildObservation_prices(TypedDict):
    end: NotRequired[str]
    start: NotRequired[str]
    stop: NotRequired[str]


class Result_ordinary_order__ChildObservation(TypedDict):
    accounting: NotRequired['Result_ordinary_order__ExecutionAccounting']
    action_ids: NotRequired[list[str]]
    budget_quote: NotRequired[str]
    children: NotRequired[list['Result_ordinary_order__ChildObservation']]
    close_reason: NotRequired[Literal['time_limit', 'loss_limit', 'profit_target', 'expired', 'early_stop', 'trailing_stop', 'insufficient_balance', 'failed', 'completed', 'inventory_retained', None]]
    closed_at: NotRequired[Union[str, None]]
    closed_epoch_seconds: NotRequired[Union[Union[int, float], None]]
    created_at: NotRequired[Union[str, None]]
    drain_requested: NotRequired[bool]
    feedback_archived: NotRequired[bool]
    member_key: NotRequired[Union[str, None]]
    native_state: NotRequired['Result_ordinary_order__Worker']
    observed_exits: NotRequired['Result_ordinary_order__ObservedExits']
    opened_epoch_seconds: NotRequired[Union[int, float]]
    orders: NotRequired[list['Result_ordinary_order__ObservedOrder']]
    pending_action: NotRequired[Literal['present', 'not_present', 'not_reported']]
    pending_proposal: NotRequired['Result_ordinary_order__PendingObservation']
    position_effect: NotRequired[Literal['open', 'close']]
    prices: NotRequired['Result_ordinary_order__ChildObservation_prices']
    reconciliation_required: NotRequired[bool]
    references: 'Result_ordinary_order__References'
    retained_snapshot_observed: NotRequired[bool]
    role: NotRequired[Literal['entry', 'exit', 'slice', 'grid', 'position', 'liquidity', 'swap', 'unknown']]
    side: NotRequired[Literal['buy', 'sell']]
    started_entry_count: NotRequired[int]
    state: NotRequired['Result_ordinary_order__Worker']
    stop_requested: NotRequired[bool]
    task_running: NotRequired[bool]
    terminal_receipts_pending: NotRequired[bool]


class Result_ordinary_order__CoordinationValueArm1(TypedDict):
    availability: Literal['reported']
    state: Literal['active', 'stop_requested', 'terminated', 'reconciliation_required', 'budget_blocked', 'authority_blocked', 'waiting_for_swap_support', 'failed']


class Result_ordinary_order__CoordinationValueArm2(TypedDict):
    availability: Literal['not_reported']
    reason: NotRequired[Literal['not_observed']]


class Result_ordinary_order__CoordinationValueArm3(TypedDict):
    availability: Literal['unavailable_state']
    reason: Literal['unrecognized_state']


Result_ordinary_order__Coordination: TypeAlias = Union['Result_ordinary_order__CoordinationValueArm1', 'Result_ordinary_order__CoordinationValueArm2', 'Result_ordinary_order__CoordinationValueArm3']


class Result_ordinary_order__ExecutionAccounting(TypedDict):
    active: NotRequired[bool]
    close_filled_base: NotRequired[str]
    entry_filled_base: NotRequired[str]
    fees_quote: NotRequired[Union[str, Union[int, float], None]]
    pnl_quote: NotRequired[Union[str, Union[int, float], None]]
    remaining_base: NotRequired[str]
    return_reported: NotRequired[Union[str, Union[int, float], None]]
    traded_quote: NotRequired[Union[str, Union[int, float], None]]
    trading: NotRequired[bool]


class Result_ordinary_order__ExecutionObservations(TypedDict):
    accounting: NotRequired['Result_ordinary_order__ExecutionAccounting']
    batch_number: NotRequired[int]
    cancellation_ids: NotRequired[list[str]]
    children: NotRequired[list['Result_ordinary_order__ChildObservation']]
    close_reason: NotRequired[Literal['time_limit', 'loss_limit', 'profit_target', 'expired', 'early_stop', 'trailing_stop', 'insufficient_balance', 'failed', 'completed', 'inventory_retained', None]]
    closed_at: NotRequired[Union[str, None]]
    closed_epoch_seconds: NotRequired[Union[Union[int, float], None]]
    created_at: NotRequired[Union[str, None]]
    cycle_number: NotRequired[int]
    drain_requested: NotRequired[bool]
    entry_ids: NotRequired[list[str]]
    error_count: NotRequired[int]
    execution_scope: NotRequired[Literal['initial_fixed_reference_cycle']]
    exit_ids: NotRequired[list[str]]
    feedback_buffer_count: NotRequired[int]
    grid_ids: NotRequired[list[str]]
    market_data_ready: NotRequired[bool]
    opened_epoch_seconds: NotRequired[Union[int, float]]
    order_intents: NotRequired[list['Result_ordinary_order__OrderIntentObservation']]
    orders: NotRequired[list['Result_ordinary_order__ObservedOrder']]
    pending_action: NotRequired[Literal['present', 'not_present', 'not_reported']]
    pending_proposal: NotRequired['Result_ordinary_order__PendingObservation']
    pending_stop_ids: NotRequired[list[str]]
    position_ids: NotRequired[list[str]]
    reconciliation_required: NotRequired[bool]
    scheduled_count: NotRequired[int]
    started_count: NotRequired[int]
    started_entry_count: NotRequired[int]
    stop_requested: NotRequired[bool]
    task_running: NotRequired[bool]
    terminal_receipts_pending: NotRequired[bool]


class Result_ordinary_order__ObservedExits_trailingArm1(TypedDict):
    activation_fraction: NotRequired[str]
    distance_fraction: NotRequired[str]


class Result_ordinary_order__ObservedExits(TypedDict):
    loss_fraction: NotRequired[Union[str, None]]
    maximum_seconds: NotRequired[Union[int, None]]
    profit_fraction: NotRequired[Union[str, None]]
    trailing: NotRequired[Union['Result_ordinary_order__ObservedExits_trailingArm1', None]]


class Result_ordinary_order__ObservedOrder(TypedDict):
    client_id: str
    fees_quote: NotRequired[str]
    filled_base: NotRequired[str]
    filled_quote: NotRequired[str]
    price: NotRequired[Union[str, None]]
    quantity: NotRequired[str]
    state: NotRequired[Literal['pending_create', 'open', 'pending_cancel', 'cancelled', 'partially_filled', 'filled', 'failed', 'unknown']]
    venue_id: NotRequired[Union[str, None]]


class Result_ordinary_order__OrderIntentObservation(TypedDict):
    client_id: str
    submission_state: Literal['prepared', 'attempted', 'outcome_unknown', 'acknowledged', 'terminal']
    venue_id: Union[str, None]


class Result_ordinary_order__PartialPolicyOrdinaryOrder_market_ref(TypedDict):
    symbol: NotRequired[str]


class Result_ordinary_order__PartialPolicyOrdinaryOrder(TypedDict):
    direction: NotRequired[Literal['buy']]
    limit_price: NotRequired[str]
    market_ref: NotRequired['Result_ordinary_order__PartialPolicyOrdinaryOrder_market_ref']
    order_placement: NotRequired[Literal['limit', 'post_only']]
    quantity: NotRequired[str]


class Result_ordinary_order__PendingObservationValueArm1(TypedDict):
    availability: Literal['reported']
    proposal: 'Result_ordinary_order__PendingProposal'


class Result_ordinary_order__PendingObservationValueArm2(TypedDict):
    availability: Literal['unreadable_record']


Result_ordinary_order__PendingObservation: TypeAlias = Union['Result_ordinary_order__PendingObservationValueArm1', 'Result_ordinary_order__PendingObservationValueArm2']


class Result_ordinary_order__PendingProposal_entriesItem(TypedDict):
    limit_price: str
    quote_quantity: str


class Result_ordinary_order__PendingProposal_inventory(TypedDict):
    base: NotRequired[str]
    quote: NotRequired[str]
    short_base: NotRequired[str]
    spot_base: NotRequired[str]


class Result_ordinary_order__PendingProposal_limits(TypedDict):
    inventory_base: NotRequired[str]
    price_ceiling: NotRequired[str]


class Result_ordinary_order__PendingProposal_market_ref(TypedDict):
    symbol: str


class Result_ordinary_order__PendingProposal_precision(TypedDict):
    base_decimals: NotRequired[int]
    quote_decimals: NotRequired[int]


class Result_ordinary_order__PendingProposal_prices(TypedDict):
    entry: NotRequired[str]
    ioc_limit: NotRequired[str]
    limit: NotRequired[str]
    reference: NotRequired[Union[str, None]]


class Result_ordinary_order__PendingProposal_range(TypedDict):
    end: NotRequired[str]
    start: NotRequired[str]
    stop: NotRequired[str]


class Result_ordinary_order__PendingProposal_references(TypedDict):
    emission_id: NotRequired[str]
    entry_batch_id: NotRequired[str]
    entry_native_execution_id: NotRequired[Union[str, None]]
    grid_id: NotRequired[str]
    level_key: NotRequired[Union[str, None]]
    member_key: NotRequired[str]
    original_id: NotRequired[str]
    position_id: NotRequired[str]
    strategy_id: NotRequired[str]


class Result_ordinary_order__PendingProposal_swap_limits(TypedDict):
    base_valuation: NotRequired[str]
    gas_amount: NotRequired[str]
    gas_valuation: NotRequired[str]
    input_amount: NotRequired[str]
    output_amount: NotRequired[str]
    quote_valuation: NotRequired[str]
    slippage_percent: NotRequired[str]


class Result_ordinary_order__PendingProposal_swap_pool(TypedDict):
    address: str
    network: str
    provider: str
    symbol: str


class Result_ordinary_order__PendingProposal_swap(TypedDict):
    direction: NotRequired[Literal['buy', 'sell']]
    limits: NotRequired['Result_ordinary_order__PendingProposal_swap_limits']
    pool: NotRequired['Result_ordinary_order__PendingProposal_swap_pool']
    quantity: NotRequired[str]


class Result_ordinary_order__PendingProposal(TypedDict):
    activation_distances: NotRequired[Union[list[str], None]]
    allocation: NotRequired[Literal['buy', 'sell', 'balanced']]
    authority: Literal['observation_only']
    binding_digest: NotRequired[str]
    created_epoch_seconds: NotRequired[Union[int, float]]
    direction: NotRequired[Literal['buy', 'sell']]
    emitted_budget_quote: NotRequired[str]
    entries: NotRequired[list['Result_ordinary_order__PendingProposal_entriesItem']]
    generation: NotRequired[int]
    inventory: NotRequired['Result_ordinary_order__PendingProposal_inventory']
    kind: Literal['position', 'entry_batch', 'grid_emission', 'order', 'position_close', 'batch_close', 'hedge_adjustment', 'liquidity_position', 'inventory_swap', 'liquidity_phase', 'quote_refresh']
    limits: NotRequired['Result_ordinary_order__PendingProposal_limits']
    market_ref: NotRequired['Result_ordinary_order__PendingProposal_market_ref']
    observed_exits: NotRequired['Result_ordinary_order__ObservedExits']
    phase: NotRequired[Literal['open', 'close']]
    placement: NotRequired[Literal['limit', 'post_only', 'market']]
    position_effect: NotRequired[Literal['open', 'close']]
    precision: NotRequired['Result_ordinary_order__PendingProposal_precision']
    prices: NotRequired['Result_ordinary_order__PendingProposal_prices']
    purpose: NotRequired[Literal['entry', 'close']]
    quantity: NotRequired[str]
    range: NotRequired['Result_ordinary_order__PendingProposal_range']
    references: NotRequired['Result_ordinary_order__PendingProposal_references']
    sequence: NotRequired[int]
    stop_position_ids: NotRequired[list[str]]
    swap: NotRequired['Result_ordinary_order__PendingProposal_swap']


class Result_ordinary_order__PolicyOrdinaryOrder_market_ref(TypedDict):
    symbol: str


class Result_ordinary_order__PolicyOrdinaryOrder(TypedDict):
    direction: Literal['buy']
    limit_price: str
    market_ref: 'Result_ordinary_order__PolicyOrdinaryOrder_market_ref'
    order_placement: Literal['limit', 'post_only']
    quantity: str


class Result_ordinary_order__ProjectionIssue(TypedDict):
    code: Literal['unreadable_record', 'unrecognized_state', 'additional_data_omitted', 'invalid_value', 'source_unavailable']
    path: str


class Result_ordinary_order__References(TypedDict):
    action_id: NotRequired[str]
    client_order_id: NotRequired[str]
    emission_id: NotRequired[str]
    execution_id: NotRequired[str]
    ledger_order_id: NotRequired[int]
    mandate_id: NotRequired[str]
    native_execution_id: NotRequired[str]
    parent_strategy_id: NotRequired[str]
    position_id: NotRequired[str]
    receipt_id: NotRequired[str]
    strategy_id: NotRequired[str]
    venue_order_id: NotRequired[Union[str, None]]


class Result_ordinary_order__Settlement(TypedDict):
    evidence: NotRequired[Literal['pre_creation_failure', 'reconciled_history', 'actual_release_witness', 'not_reported']]
    exposure: Literal['not_established']
    risk_release: Literal['confirmed', 'not_confirmed', 'not_reported']


class Result_ordinary_order__StopReceipt(TypedDict):
    acknowledgement: Literal['requested', 'uncertain', 'not_reported', 'already_closed_observed']
    attempted_child_count: NotRequired[int]
    exposure: Literal['not_established']
    risk_release: Literal['confirmed', 'not_confirmed', 'not_reported']


class Result_ordinary_order__Submission(TypedDict):
    next_action: NotRequired[Literal['read_same_original', 'reconcile', 'contact_operator']]
    receipt: NotRequired[Literal['creation_acknowledged', 'not_started', 'outcome_unknown', 'unavailable']]
    state: Literal['pending', 'claimed', 'dispatching', 'outcome_unknown', 'acknowledged', 'failed']


class Result_ordinary_order__WorkerValueArm1(TypedDict):
    availability: Literal['reported']
    state: Literal['active', 'stop_requested', 'reconciliation_required', 'authority_or_market_blocked', 'creation_uncertain', 'waiting_for_swap_support', 'waiting_for_admission', 'completed', 'created', 'starting', 'shutting_down', 'terminated', 'awaiting_cycle_admission']


class Result_ordinary_order__WorkerValueArm2(TypedDict):
    availability: Literal['not_reported']
    reason: NotRequired[Literal['not_observed']]


class Result_ordinary_order__WorkerValueArm3(TypedDict):
    availability: Literal['unavailable_state']
    reason: Literal['unrecognized_state']


Result_ordinary_order__Worker: TypeAlias = Union['Result_ordinary_order__WorkerValueArm1', 'Result_ordinary_order__WorkerValueArm2', 'Result_ordinary_order__WorkerValueArm3']


class Result_timed__ChildObservation_prices(TypedDict):
    end: NotRequired[str]
    start: NotRequired[str]
    stop: NotRequired[str]


class Result_timed__ChildObservation(TypedDict):
    accounting: NotRequired['Result_timed__ExecutionAccounting']
    action_ids: NotRequired[list[str]]
    budget_quote: NotRequired[str]
    children: NotRequired[list['Result_timed__ChildObservation']]
    close_reason: NotRequired[Literal['time_limit', 'loss_limit', 'profit_target', 'expired', 'early_stop', 'trailing_stop', 'insufficient_balance', 'failed', 'completed', 'inventory_retained', None]]
    closed_at: NotRequired[Union[str, None]]
    closed_epoch_seconds: NotRequired[Union[Union[int, float], None]]
    created_at: NotRequired[Union[str, None]]
    drain_requested: NotRequired[bool]
    feedback_archived: NotRequired[bool]
    member_key: NotRequired[Union[str, None]]
    native_state: NotRequired['Result_timed__Worker']
    observed_exits: NotRequired['Result_timed__ObservedExits']
    opened_epoch_seconds: NotRequired[Union[int, float]]
    orders: NotRequired[list['Result_timed__ObservedOrder']]
    pending_action: NotRequired[Literal['present', 'not_present', 'not_reported']]
    pending_proposal: NotRequired['Result_timed__PendingObservation']
    position_effect: NotRequired[Literal['open', 'close']]
    prices: NotRequired['Result_timed__ChildObservation_prices']
    reconciliation_required: NotRequired[bool]
    references: 'Result_timed__References'
    retained_snapshot_observed: NotRequired[bool]
    role: NotRequired[Literal['entry', 'exit', 'slice', 'grid', 'position', 'liquidity', 'swap', 'unknown']]
    side: NotRequired[Literal['buy', 'sell']]
    started_entry_count: NotRequired[int]
    state: NotRequired['Result_timed__Worker']
    stop_requested: NotRequired[bool]
    task_running: NotRequired[bool]
    terminal_receipts_pending: NotRequired[bool]


class Result_timed__CoordinationValueArm1(TypedDict):
    availability: Literal['reported']
    state: Literal['active', 'stop_requested', 'terminated', 'reconciliation_required', 'budget_blocked', 'authority_blocked', 'waiting_for_swap_support', 'failed']


class Result_timed__CoordinationValueArm2(TypedDict):
    availability: Literal['not_reported']
    reason: NotRequired[Literal['not_observed']]


class Result_timed__CoordinationValueArm3(TypedDict):
    availability: Literal['unavailable_state']
    reason: Literal['unrecognized_state']


Result_timed__Coordination: TypeAlias = Union['Result_timed__CoordinationValueArm1', 'Result_timed__CoordinationValueArm2', 'Result_timed__CoordinationValueArm3']


class Result_timed__ExecutionAccounting(TypedDict):
    active: NotRequired[bool]
    close_filled_base: NotRequired[str]
    entry_filled_base: NotRequired[str]
    fees_quote: NotRequired[Union[str, Union[int, float], None]]
    pnl_quote: NotRequired[Union[str, Union[int, float], None]]
    remaining_base: NotRequired[str]
    return_reported: NotRequired[Union[str, Union[int, float], None]]
    traded_quote: NotRequired[Union[str, Union[int, float], None]]
    trading: NotRequired[bool]


class Result_timed__ExecutionObservations(TypedDict):
    accounting: NotRequired['Result_timed__ExecutionAccounting']
    batch_number: NotRequired[int]
    cancellation_ids: NotRequired[list[str]]
    children: NotRequired[list['Result_timed__ChildObservation']]
    close_reason: NotRequired[Literal['time_limit', 'loss_limit', 'profit_target', 'expired', 'early_stop', 'trailing_stop', 'insufficient_balance', 'failed', 'completed', 'inventory_retained', None]]
    closed_at: NotRequired[Union[str, None]]
    closed_epoch_seconds: NotRequired[Union[Union[int, float], None]]
    created_at: NotRequired[Union[str, None]]
    cycle_number: NotRequired[int]
    drain_requested: NotRequired[bool]
    entry_ids: NotRequired[list[str]]
    error_count: NotRequired[int]
    execution_scope: NotRequired[Literal['initial_fixed_reference_cycle']]
    exit_ids: NotRequired[list[str]]
    feedback_buffer_count: NotRequired[int]
    grid_ids: NotRequired[list[str]]
    market_data_ready: NotRequired[bool]
    opened_epoch_seconds: NotRequired[Union[int, float]]
    order_intents: NotRequired[list['Result_timed__OrderIntentObservation']]
    orders: NotRequired[list['Result_timed__ObservedOrder']]
    pending_action: NotRequired[Literal['present', 'not_present', 'not_reported']]
    pending_proposal: NotRequired['Result_timed__PendingObservation']
    pending_stop_ids: NotRequired[list[str]]
    position_ids: NotRequired[list[str]]
    reconciliation_required: NotRequired[bool]
    scheduled_count: NotRequired[int]
    started_count: NotRequired[int]
    started_entry_count: NotRequired[int]
    stop_requested: NotRequired[bool]
    task_running: NotRequired[bool]
    terminal_receipts_pending: NotRequired[bool]


class Result_timed__ObservedExits_trailingArm1(TypedDict):
    activation_fraction: NotRequired[str]
    distance_fraction: NotRequired[str]


class Result_timed__ObservedExits(TypedDict):
    loss_fraction: NotRequired[Union[str, None]]
    maximum_seconds: NotRequired[Union[int, None]]
    profit_fraction: NotRequired[Union[str, None]]
    trailing: NotRequired[Union['Result_timed__ObservedExits_trailingArm1', None]]


class Result_timed__ObservedOrder(TypedDict):
    client_id: str
    fees_quote: NotRequired[str]
    filled_base: NotRequired[str]
    filled_quote: NotRequired[str]
    price: NotRequired[Union[str, None]]
    quantity: NotRequired[str]
    state: NotRequired[Literal['pending_create', 'open', 'pending_cancel', 'cancelled', 'partially_filled', 'filled', 'failed', 'unknown']]
    venue_id: NotRequired[Union[str, None]]


class Result_timed__OrderIntentObservation(TypedDict):
    client_id: str
    submission_state: Literal['prepared', 'attempted', 'outcome_unknown', 'acknowledged', 'terminal']
    venue_id: Union[str, None]


class Result_timed__PartialPolicyTimed_market_ref(TypedDict):
    symbol: NotRequired[str]


class Result_timed__PartialPolicyTimed(TypedDict):
    direction: NotRequired[Literal['buy']]
    interval_seconds: NotRequired[int]
    limit_price: NotRequired[str]
    market_ref: NotRequired['Result_timed__PartialPolicyTimed_market_ref']
    quantity: NotRequired[str]
    slice_count: NotRequired[int]


class Result_timed__PendingObservationValueArm1(TypedDict):
    availability: Literal['reported']
    proposal: 'Result_timed__PendingProposal'


class Result_timed__PendingObservationValueArm2(TypedDict):
    availability: Literal['unreadable_record']


Result_timed__PendingObservation: TypeAlias = Union['Result_timed__PendingObservationValueArm1', 'Result_timed__PendingObservationValueArm2']


class Result_timed__PendingProposal_entriesItem(TypedDict):
    limit_price: str
    quote_quantity: str


class Result_timed__PendingProposal_inventory(TypedDict):
    base: NotRequired[str]
    quote: NotRequired[str]
    short_base: NotRequired[str]
    spot_base: NotRequired[str]


class Result_timed__PendingProposal_limits(TypedDict):
    inventory_base: NotRequired[str]
    price_ceiling: NotRequired[str]


class Result_timed__PendingProposal_market_ref(TypedDict):
    symbol: str


class Result_timed__PendingProposal_precision(TypedDict):
    base_decimals: NotRequired[int]
    quote_decimals: NotRequired[int]


class Result_timed__PendingProposal_prices(TypedDict):
    entry: NotRequired[str]
    ioc_limit: NotRequired[str]
    limit: NotRequired[str]
    reference: NotRequired[Union[str, None]]


class Result_timed__PendingProposal_range(TypedDict):
    end: NotRequired[str]
    start: NotRequired[str]
    stop: NotRequired[str]


class Result_timed__PendingProposal_references(TypedDict):
    emission_id: NotRequired[str]
    entry_batch_id: NotRequired[str]
    entry_native_execution_id: NotRequired[Union[str, None]]
    grid_id: NotRequired[str]
    level_key: NotRequired[Union[str, None]]
    member_key: NotRequired[str]
    original_id: NotRequired[str]
    position_id: NotRequired[str]
    strategy_id: NotRequired[str]


class Result_timed__PendingProposal_swap_limits(TypedDict):
    base_valuation: NotRequired[str]
    gas_amount: NotRequired[str]
    gas_valuation: NotRequired[str]
    input_amount: NotRequired[str]
    output_amount: NotRequired[str]
    quote_valuation: NotRequired[str]
    slippage_percent: NotRequired[str]


class Result_timed__PendingProposal_swap_pool(TypedDict):
    address: str
    network: str
    provider: str
    symbol: str


class Result_timed__PendingProposal_swap(TypedDict):
    direction: NotRequired[Literal['buy', 'sell']]
    limits: NotRequired['Result_timed__PendingProposal_swap_limits']
    pool: NotRequired['Result_timed__PendingProposal_swap_pool']
    quantity: NotRequired[str]


class Result_timed__PendingProposal(TypedDict):
    activation_distances: NotRequired[Union[list[str], None]]
    allocation: NotRequired[Literal['buy', 'sell', 'balanced']]
    authority: Literal['observation_only']
    binding_digest: NotRequired[str]
    created_epoch_seconds: NotRequired[Union[int, float]]
    direction: NotRequired[Literal['buy', 'sell']]
    emitted_budget_quote: NotRequired[str]
    entries: NotRequired[list['Result_timed__PendingProposal_entriesItem']]
    generation: NotRequired[int]
    inventory: NotRequired['Result_timed__PendingProposal_inventory']
    kind: Literal['position', 'entry_batch', 'grid_emission', 'order', 'position_close', 'batch_close', 'hedge_adjustment', 'liquidity_position', 'inventory_swap', 'liquidity_phase', 'quote_refresh']
    limits: NotRequired['Result_timed__PendingProposal_limits']
    market_ref: NotRequired['Result_timed__PendingProposal_market_ref']
    observed_exits: NotRequired['Result_timed__ObservedExits']
    phase: NotRequired[Literal['open', 'close']]
    placement: NotRequired[Literal['limit', 'post_only', 'market']]
    position_effect: NotRequired[Literal['open', 'close']]
    precision: NotRequired['Result_timed__PendingProposal_precision']
    prices: NotRequired['Result_timed__PendingProposal_prices']
    purpose: NotRequired[Literal['entry', 'close']]
    quantity: NotRequired[str]
    range: NotRequired['Result_timed__PendingProposal_range']
    references: NotRequired['Result_timed__PendingProposal_references']
    sequence: NotRequired[int]
    stop_position_ids: NotRequired[list[str]]
    swap: NotRequired['Result_timed__PendingProposal_swap']


class Result_timed__PolicyTimed_market_ref(TypedDict):
    symbol: str


class Result_timed__PolicyTimed(TypedDict):
    direction: Literal['buy']
    interval_seconds: int
    limit_price: str
    market_ref: 'Result_timed__PolicyTimed_market_ref'
    quantity: str
    slice_count: int


class Result_timed__ProjectionIssue(TypedDict):
    code: Literal['unreadable_record', 'unrecognized_state', 'additional_data_omitted', 'invalid_value', 'source_unavailable']
    path: str


class Result_timed__References(TypedDict):
    action_id: NotRequired[str]
    client_order_id: NotRequired[str]
    emission_id: NotRequired[str]
    execution_id: NotRequired[str]
    ledger_order_id: NotRequired[int]
    mandate_id: NotRequired[str]
    native_execution_id: NotRequired[str]
    parent_strategy_id: NotRequired[str]
    position_id: NotRequired[str]
    receipt_id: NotRequired[str]
    strategy_id: NotRequired[str]
    venue_order_id: NotRequired[Union[str, None]]


class Result_timed__Settlement(TypedDict):
    evidence: NotRequired[Literal['pre_creation_failure', 'reconciled_history', 'actual_release_witness', 'not_reported']]
    exposure: Literal['not_established']
    risk_release: Literal['confirmed', 'not_confirmed', 'not_reported']


class Result_timed__StopReceipt(TypedDict):
    acknowledgement: Literal['requested', 'uncertain', 'not_reported', 'already_closed_observed']
    attempted_child_count: NotRequired[int]
    exposure: Literal['not_established']
    risk_release: Literal['confirmed', 'not_confirmed', 'not_reported']


class Result_timed__Submission(TypedDict):
    next_action: NotRequired[Literal['read_same_original', 'reconcile', 'contact_operator']]
    receipt: NotRequired[Literal['creation_acknowledged', 'not_started', 'outcome_unknown', 'unavailable']]
    state: Literal['pending', 'claimed', 'dispatching', 'outcome_unknown', 'acknowledged', 'failed']


class Result_timed__WorkerValueArm1(TypedDict):
    availability: Literal['reported']
    state: Literal['active', 'stop_requested', 'reconciliation_required', 'authority_or_market_blocked', 'creation_uncertain', 'waiting_for_swap_support', 'waiting_for_admission', 'completed', 'created', 'starting', 'shutting_down', 'terminated', 'awaiting_cycle_admission']


class Result_timed__WorkerValueArm2(TypedDict):
    availability: Literal['not_reported']
    reason: NotRequired[Literal['not_observed']]


class Result_timed__WorkerValueArm3(TypedDict):
    availability: Literal['unavailable_state']
    reason: Literal['unrecognized_state']


Result_timed__Worker: TypeAlias = Union['Result_timed__WorkerValueArm1', 'Result_timed__WorkerValueArm2', 'Result_timed__WorkerValueArm3']


class RequestSnapshotValueArm1_intentArm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_ordinary_order__PolicyOrdinaryOrder'


class RequestSnapshotValueArm1_intentArm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_ordinary_order__PartialPolicyOrdinaryOrder'


class RequestSnapshotValueArm1_intentArm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class RequestSnapshotValueArm1(TypedDict):
    account_id: str
    contract_version: Literal[4]
    coordination: NotRequired['Result_ordinary_order__Coordination']
    intent: NotRequired[Union['RequestSnapshotValueArm1_intentArm1', 'RequestSnapshotValueArm1_intentArm2', 'RequestSnapshotValueArm1_intentArm3']]
    observations: NotRequired['Result_ordinary_order__ExecutionObservations']
    operation: Literal['submit', 'read', 'stop']
    projection_issues: list['Result_ordinary_order__ProjectionIssue']
    references: 'Result_ordinary_order__References'
    request_key: str
    settlement: NotRequired['Result_ordinary_order__Settlement']
    stop: NotRequired['Result_ordinary_order__StopReceipt']
    submission: NotRequired['Result_ordinary_order__Submission']
    task: Literal['ordinary_order']
    worker: NotRequired['Result_ordinary_order__Worker']


class RequestSnapshotValueArm2_intentArm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_market_making__PolicyMarketMaking'


class RequestSnapshotValueArm2_intentArm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_market_making__PartialPolicyMarketMaking'


class RequestSnapshotValueArm2_intentArm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class RequestSnapshotValueArm2(TypedDict):
    account_id: str
    contract_version: Literal[4]
    coordination: NotRequired['Result_market_making__Coordination']
    intent: NotRequired[Union['RequestSnapshotValueArm2_intentArm1', 'RequestSnapshotValueArm2_intentArm2', 'RequestSnapshotValueArm2_intentArm3']]
    observations: NotRequired['Result_market_making__ExecutionObservations']
    operation: Literal['submit', 'read', 'stop']
    projection_issues: list['Result_market_making__ProjectionIssue']
    references: 'Result_market_making__References'
    request_key: str
    settlement: NotRequired['Result_market_making__Settlement']
    stop: NotRequired['Result_market_making__StopReceipt']
    submission: NotRequired['Result_market_making__Submission']
    task: Literal['market_making']
    worker: NotRequired['Result_market_making__Worker']


class RequestSnapshotValueArm3_intentArm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_timed__PolicyTimed'


class RequestSnapshotValueArm3_intentArm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_timed__PartialPolicyTimed'


class RequestSnapshotValueArm3_intentArm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class RequestSnapshotValueArm3(TypedDict):
    account_id: str
    contract_version: Literal[4]
    coordination: NotRequired['Result_timed__Coordination']
    intent: NotRequired[Union['RequestSnapshotValueArm3_intentArm1', 'RequestSnapshotValueArm3_intentArm2', 'RequestSnapshotValueArm3_intentArm3']]
    observations: NotRequired['Result_timed__ExecutionObservations']
    operation: Literal['submit', 'read', 'stop']
    projection_issues: list['Result_timed__ProjectionIssue']
    references: 'Result_timed__References'
    request_key: str
    settlement: NotRequired['Result_timed__Settlement']
    stop: NotRequired['Result_timed__StopReceipt']
    submission: NotRequired['Result_timed__Submission']
    task: Literal['timed']
    worker: NotRequired['Result_timed__Worker']


RequestSnapshot: TypeAlias = Union['RequestSnapshotValueArm1', 'RequestSnapshotValueArm2', 'RequestSnapshotValueArm3']


class Result_market_making_ordinary_order__ChildObservation_prices(TypedDict):
    end: NotRequired[str]
    start: NotRequired[str]
    stop: NotRequired[str]


class Result_market_making_ordinary_order__ChildObservation(TypedDict):
    accounting: NotRequired['Result_market_making_ordinary_order__ExecutionAccounting']
    action_ids: NotRequired[list[str]]
    budget_quote: NotRequired[str]
    children: NotRequired[list['Result_market_making_ordinary_order__ChildObservation']]
    close_reason: NotRequired[Literal['time_limit', 'loss_limit', 'profit_target', 'expired', 'early_stop', 'trailing_stop', 'insufficient_balance', 'failed', 'completed', 'inventory_retained', None]]
    closed_at: NotRequired[Union[str, None]]
    closed_epoch_seconds: NotRequired[Union[Union[int, float], None]]
    created_at: NotRequired[Union[str, None]]
    drain_requested: NotRequired[bool]
    feedback_archived: NotRequired[bool]
    member_key: NotRequired[Union[str, None]]
    native_state: NotRequired['Result_market_making_ordinary_order__Worker']
    observed_exits: NotRequired['Result_market_making_ordinary_order__ObservedExits']
    opened_epoch_seconds: NotRequired[Union[int, float]]
    orders: NotRequired[list['Result_market_making_ordinary_order__ObservedOrder']]
    pending_action: NotRequired[Literal['present', 'not_present', 'not_reported']]
    pending_proposal: NotRequired['Result_market_making_ordinary_order__PendingObservation']
    position_effect: NotRequired[Literal['open', 'close']]
    prices: NotRequired['Result_market_making_ordinary_order__ChildObservation_prices']
    reconciliation_required: NotRequired[bool]
    references: 'Result_market_making_ordinary_order__References'
    retained_snapshot_observed: NotRequired[bool]
    role: NotRequired[Literal['entry', 'exit', 'slice', 'grid', 'position', 'liquidity', 'swap', 'unknown']]
    side: NotRequired[Literal['buy', 'sell']]
    started_entry_count: NotRequired[int]
    state: NotRequired['Result_market_making_ordinary_order__Worker']
    stop_requested: NotRequired[bool]
    task_running: NotRequired[bool]
    terminal_receipts_pending: NotRequired[bool]


class Result_market_making_ordinary_order__CoordinationValueArm1(TypedDict):
    availability: Literal['reported']
    state: Literal['active', 'stop_requested', 'terminated', 'reconciliation_required', 'budget_blocked', 'authority_blocked', 'waiting_for_swap_support', 'failed']


class Result_market_making_ordinary_order__CoordinationValueArm2(TypedDict):
    availability: Literal['not_reported']
    reason: NotRequired[Literal['not_observed']]


class Result_market_making_ordinary_order__CoordinationValueArm3(TypedDict):
    availability: Literal['unavailable_state']
    reason: Literal['unrecognized_state']


Result_market_making_ordinary_order__Coordination: TypeAlias = Union['Result_market_making_ordinary_order__CoordinationValueArm1', 'Result_market_making_ordinary_order__CoordinationValueArm2', 'Result_market_making_ordinary_order__CoordinationValueArm3']


class Result_market_making_ordinary_order__ExecutionAccounting(TypedDict):
    active: NotRequired[bool]
    close_filled_base: NotRequired[str]
    entry_filled_base: NotRequired[str]
    fees_quote: NotRequired[Union[str, Union[int, float], None]]
    pnl_quote: NotRequired[Union[str, Union[int, float], None]]
    remaining_base: NotRequired[str]
    return_reported: NotRequired[Union[str, Union[int, float], None]]
    traded_quote: NotRequired[Union[str, Union[int, float], None]]
    trading: NotRequired[bool]


class Result_market_making_ordinary_order__ExecutionObservations(TypedDict):
    accounting: NotRequired['Result_market_making_ordinary_order__ExecutionAccounting']
    batch_number: NotRequired[int]
    cancellation_ids: NotRequired[list[str]]
    children: NotRequired[list['Result_market_making_ordinary_order__ChildObservation']]
    close_reason: NotRequired[Literal['time_limit', 'loss_limit', 'profit_target', 'expired', 'early_stop', 'trailing_stop', 'insufficient_balance', 'failed', 'completed', 'inventory_retained', None]]
    closed_at: NotRequired[Union[str, None]]
    closed_epoch_seconds: NotRequired[Union[Union[int, float], None]]
    created_at: NotRequired[Union[str, None]]
    cycle_number: NotRequired[int]
    drain_requested: NotRequired[bool]
    entry_ids: NotRequired[list[str]]
    error_count: NotRequired[int]
    execution_scope: NotRequired[Literal['initial_fixed_reference_cycle']]
    exit_ids: NotRequired[list[str]]
    feedback_buffer_count: NotRequired[int]
    grid_ids: NotRequired[list[str]]
    market_data_ready: NotRequired[bool]
    opened_epoch_seconds: NotRequired[Union[int, float]]
    order_intents: NotRequired[list['Result_market_making_ordinary_order__OrderIntentObservation']]
    orders: NotRequired[list['Result_market_making_ordinary_order__ObservedOrder']]
    pending_action: NotRequired[Literal['present', 'not_present', 'not_reported']]
    pending_proposal: NotRequired['Result_market_making_ordinary_order__PendingObservation']
    pending_stop_ids: NotRequired[list[str]]
    position_ids: NotRequired[list[str]]
    reconciliation_required: NotRequired[bool]
    scheduled_count: NotRequired[int]
    started_count: NotRequired[int]
    started_entry_count: NotRequired[int]
    stop_requested: NotRequired[bool]
    task_running: NotRequired[bool]
    terminal_receipts_pending: NotRequired[bool]


class Result_market_making_ordinary_order__ObservedExits_trailingArm1(TypedDict):
    activation_fraction: NotRequired[str]
    distance_fraction: NotRequired[str]


class Result_market_making_ordinary_order__ObservedExits(TypedDict):
    loss_fraction: NotRequired[Union[str, None]]
    maximum_seconds: NotRequired[Union[int, None]]
    profit_fraction: NotRequired[Union[str, None]]
    trailing: NotRequired[Union['Result_market_making_ordinary_order__ObservedExits_trailingArm1', None]]


class Result_market_making_ordinary_order__ObservedOrder(TypedDict):
    client_id: str
    fees_quote: NotRequired[str]
    filled_base: NotRequired[str]
    filled_quote: NotRequired[str]
    price: NotRequired[Union[str, None]]
    quantity: NotRequired[str]
    state: NotRequired[Literal['pending_create', 'open', 'pending_cancel', 'cancelled', 'partially_filled', 'filled', 'failed', 'unknown']]
    venue_id: NotRequired[Union[str, None]]


class Result_market_making_ordinary_order__OrderIntentObservation(TypedDict):
    client_id: str
    submission_state: Literal['prepared', 'attempted', 'outcome_unknown', 'acknowledged', 'terminal']
    venue_id: Union[str, None]


class Result_market_making_ordinary_order__PartialPolicyMarketMaking_market_ref(TypedDict):
    symbol: NotRequired[str]


class Result_market_making_ordinary_order__PartialPolicyMarketMaking(TypedDict):
    inventory_base: NotRequired[str]
    market_ref: NotRequired['Result_market_making_ordinary_order__PartialPolicyMarketMaking_market_ref']
    price_ceiling: NotRequired[str]
    profit_fraction: NotRequired[str]
    quantity_per_side: NotRequired[str]
    refresh_seconds: NotRequired[int]
    spread_fraction: NotRequired[str]


class Result_market_making_ordinary_order__PartialPolicyOrdinaryOrder_market_ref(TypedDict):
    symbol: NotRequired[str]


class Result_market_making_ordinary_order__PartialPolicyOrdinaryOrder(TypedDict):
    direction: NotRequired[Literal['buy']]
    limit_price: NotRequired[str]
    market_ref: NotRequired['Result_market_making_ordinary_order__PartialPolicyOrdinaryOrder_market_ref']
    order_placement: NotRequired[Literal['limit', 'post_only']]
    quantity: NotRequired[str]


class Result_market_making_ordinary_order__PartialPolicyQuoteCycle_market_ref(TypedDict):
    symbol: NotRequired[str]


class Result_market_making_ordinary_order__PartialPolicyQuoteCycle(TypedDict):
    inventory_base: NotRequired[str]
    market_ref: NotRequired['Result_market_making_ordinary_order__PartialPolicyQuoteCycle_market_ref']
    price_ceiling: NotRequired[str]
    profit_fraction: NotRequired[str]
    quantity_per_side: NotRequired[str]
    reference_price: NotRequired[str]
    spread_fraction: NotRequired[str]


class Result_market_making_ordinary_order__PendingObservationValueArm1(TypedDict):
    availability: Literal['reported']
    proposal: 'Result_market_making_ordinary_order__PendingProposal'


class Result_market_making_ordinary_order__PendingObservationValueArm2(TypedDict):
    availability: Literal['unreadable_record']


Result_market_making_ordinary_order__PendingObservation: TypeAlias = Union['Result_market_making_ordinary_order__PendingObservationValueArm1', 'Result_market_making_ordinary_order__PendingObservationValueArm2']


class Result_market_making_ordinary_order__PendingProposal_cycleArm2_levelsItem(TypedDict):
    direction: Literal['buy', 'sell']
    entry_price: str
    exit_price: str
    key: Literal['buy_0', 'sell_0']


class Result_market_making_ordinary_order__PendingProposal_cycleArm2_policyArm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_market_making_ordinary_order__PolicyQuoteCycle'


class Result_market_making_ordinary_order__PendingProposal_cycleArm2_policyArm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_market_making_ordinary_order__PartialPolicyQuoteCycle'


class Result_market_making_ordinary_order__PendingProposal_cycleArm2_policyArm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class Result_market_making_ordinary_order__PendingProposal_cycleArm2_references(TypedDict):
    strategy_id: str


class Result_market_making_ordinary_order__PendingProposal_cycleArm2(TypedDict):
    generation: int
    levels: list['Result_market_making_ordinary_order__PendingProposal_cycleArm2_levelsItem']
    policy: Union['Result_market_making_ordinary_order__PendingProposal_cycleArm2_policyArm1', 'Result_market_making_ordinary_order__PendingProposal_cycleArm2_policyArm2', 'Result_market_making_ordinary_order__PendingProposal_cycleArm2_policyArm3']
    references: 'Result_market_making_ordinary_order__PendingProposal_cycleArm2_references'


class Result_market_making_ordinary_order__PendingProposal_entriesItem(TypedDict):
    limit_price: str
    quote_quantity: str


class Result_market_making_ordinary_order__PendingProposal_inventory(TypedDict):
    base: NotRequired[str]
    quote: NotRequired[str]
    short_base: NotRequired[str]
    spot_base: NotRequired[str]


class Result_market_making_ordinary_order__PendingProposal_limits(TypedDict):
    inventory_base: NotRequired[str]
    price_ceiling: NotRequired[str]


class Result_market_making_ordinary_order__PendingProposal_market_ref(TypedDict):
    symbol: str


class Result_market_making_ordinary_order__PendingProposal_policyArm1Arm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_market_making_ordinary_order__PolicyQuoteCycle'


class Result_market_making_ordinary_order__PendingProposal_policyArm1Arm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_market_making_ordinary_order__PartialPolicyQuoteCycle'


class Result_market_making_ordinary_order__PendingProposal_policyArm1Arm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class Result_market_making_ordinary_order__PendingProposal_precision(TypedDict):
    base_decimals: NotRequired[int]
    quote_decimals: NotRequired[int]


class Result_market_making_ordinary_order__PendingProposal_prices(TypedDict):
    entry: NotRequired[str]
    ioc_limit: NotRequired[str]
    limit: NotRequired[str]
    reference: NotRequired[Union[str, None]]


class Result_market_making_ordinary_order__PendingProposal_range(TypedDict):
    end: NotRequired[str]
    start: NotRequired[str]
    stop: NotRequired[str]


class Result_market_making_ordinary_order__PendingProposal_references(TypedDict):
    emission_id: NotRequired[str]
    entry_batch_id: NotRequired[str]
    entry_native_execution_id: NotRequired[Union[str, None]]
    grid_id: NotRequired[str]
    level_key: NotRequired[Union[str, None]]
    member_key: NotRequired[str]
    original_id: NotRequired[str]
    position_id: NotRequired[str]
    strategy_id: NotRequired[str]


class Result_market_making_ordinary_order__PendingProposal_swap_limits(TypedDict):
    base_valuation: NotRequired[str]
    gas_amount: NotRequired[str]
    gas_valuation: NotRequired[str]
    input_amount: NotRequired[str]
    output_amount: NotRequired[str]
    quote_valuation: NotRequired[str]
    slippage_percent: NotRequired[str]


class Result_market_making_ordinary_order__PendingProposal_swap_pool(TypedDict):
    address: str
    network: str
    provider: str
    symbol: str


class Result_market_making_ordinary_order__PendingProposal_swap(TypedDict):
    direction: NotRequired[Literal['buy', 'sell']]
    limits: NotRequired['Result_market_making_ordinary_order__PendingProposal_swap_limits']
    pool: NotRequired['Result_market_making_ordinary_order__PendingProposal_swap_pool']
    quantity: NotRequired[str]


class Result_market_making_ordinary_order__PendingProposal(TypedDict):
    activation_distances: NotRequired[Union[list[str], None]]
    allocation: NotRequired[Literal['buy', 'sell', 'balanced']]
    authority: Literal['observation_only']
    binding_digest: NotRequired[str]
    created_epoch_seconds: NotRequired[Union[int, float]]
    cycle: NotRequired[Union[None, 'Result_market_making_ordinary_order__PendingProposal_cycleArm2']]
    direction: NotRequired[Literal['buy', 'sell']]
    emitted_budget_quote: NotRequired[str]
    entries: NotRequired[list['Result_market_making_ordinary_order__PendingProposal_entriesItem']]
    generation: NotRequired[int]
    inventory: NotRequired['Result_market_making_ordinary_order__PendingProposal_inventory']
    kind: Literal['position', 'entry_batch', 'grid_emission', 'order', 'position_close', 'batch_close', 'hedge_adjustment', 'liquidity_position', 'inventory_swap', 'liquidity_phase', 'quote_refresh']
    limits: NotRequired['Result_market_making_ordinary_order__PendingProposal_limits']
    market_ref: NotRequired['Result_market_making_ordinary_order__PendingProposal_market_ref']
    observed_exits: NotRequired['Result_market_making_ordinary_order__ObservedExits']
    phase: NotRequired[Literal['open', 'close']]
    placement: NotRequired[Literal['limit', 'post_only', 'market']]
    policy: NotRequired[Union['Result_market_making_ordinary_order__PendingProposal_policyArm1Arm1', 'Result_market_making_ordinary_order__PendingProposal_policyArm1Arm2', 'Result_market_making_ordinary_order__PendingProposal_policyArm1Arm3']]
    position_effect: NotRequired[Literal['open', 'close']]
    precision: NotRequired['Result_market_making_ordinary_order__PendingProposal_precision']
    prices: NotRequired['Result_market_making_ordinary_order__PendingProposal_prices']
    purpose: NotRequired[Literal['entry', 'close']]
    quantity: NotRequired[str]
    range: NotRequired['Result_market_making_ordinary_order__PendingProposal_range']
    references: NotRequired['Result_market_making_ordinary_order__PendingProposal_references']
    sequence: NotRequired[int]
    stop_position_ids: NotRequired[list[str]]
    swap: NotRequired['Result_market_making_ordinary_order__PendingProposal_swap']


class Result_market_making_ordinary_order__PolicyMarketMaking_market_ref(TypedDict):
    symbol: str


class Result_market_making_ordinary_order__PolicyMarketMaking(TypedDict):
    inventory_base: str
    market_ref: 'Result_market_making_ordinary_order__PolicyMarketMaking_market_ref'
    price_ceiling: str
    profit_fraction: str
    quantity_per_side: str
    refresh_seconds: int
    spread_fraction: str


class Result_market_making_ordinary_order__PolicyOrdinaryOrder_market_ref(TypedDict):
    symbol: str


class Result_market_making_ordinary_order__PolicyOrdinaryOrder(TypedDict):
    direction: Literal['buy']
    limit_price: str
    market_ref: 'Result_market_making_ordinary_order__PolicyOrdinaryOrder_market_ref'
    order_placement: Literal['limit', 'post_only']
    quantity: str


class Result_market_making_ordinary_order__PolicyQuoteCycle_market_ref(TypedDict):
    symbol: str


class Result_market_making_ordinary_order__PolicyQuoteCycle(TypedDict):
    inventory_base: str
    market_ref: 'Result_market_making_ordinary_order__PolicyQuoteCycle_market_ref'
    price_ceiling: str
    profit_fraction: str
    quantity_per_side: str
    reference_price: str
    spread_fraction: str


class Result_market_making_ordinary_order__ProjectionIssue(TypedDict):
    code: Literal['unreadable_record', 'unrecognized_state', 'additional_data_omitted', 'invalid_value', 'source_unavailable']
    path: str


class Result_market_making_ordinary_order__References(TypedDict):
    action_id: NotRequired[str]
    client_order_id: NotRequired[str]
    emission_id: NotRequired[str]
    execution_id: NotRequired[str]
    ledger_order_id: NotRequired[int]
    mandate_id: NotRequired[str]
    native_execution_id: NotRequired[str]
    parent_strategy_id: NotRequired[str]
    position_id: NotRequired[str]
    receipt_id: NotRequired[str]
    strategy_id: NotRequired[str]
    venue_order_id: NotRequired[Union[str, None]]


class Result_market_making_ordinary_order__Settlement(TypedDict):
    evidence: NotRequired[Literal['pre_creation_failure', 'reconciled_history', 'actual_release_witness', 'not_reported']]
    exposure: Literal['not_established']
    risk_release: Literal['confirmed', 'not_confirmed', 'not_reported']


class Result_market_making_ordinary_order__StopReceipt(TypedDict):
    acknowledgement: Literal['requested', 'uncertain', 'not_reported', 'already_closed_observed']
    attempted_child_count: NotRequired[int]
    exposure: Literal['not_established']
    risk_release: Literal['confirmed', 'not_confirmed', 'not_reported']


class Result_market_making_ordinary_order__Submission(TypedDict):
    next_action: NotRequired[Literal['read_same_original', 'reconcile', 'contact_operator']]
    receipt: NotRequired[Literal['creation_acknowledged', 'not_started', 'outcome_unknown', 'unavailable']]
    state: Literal['pending', 'claimed', 'dispatching', 'outcome_unknown', 'acknowledged', 'failed']


class Result_market_making_ordinary_order__WorkerValueArm1(TypedDict):
    availability: Literal['reported']
    state: Literal['active', 'stop_requested', 'reconciliation_required', 'authority_or_market_blocked', 'creation_uncertain', 'waiting_for_swap_support', 'waiting_for_admission', 'completed', 'created', 'starting', 'shutting_down', 'terminated', 'awaiting_cycle_admission']


class Result_market_making_ordinary_order__WorkerValueArm2(TypedDict):
    availability: Literal['not_reported']
    reason: NotRequired[Literal['not_observed']]


class Result_market_making_ordinary_order__WorkerValueArm3(TypedDict):
    availability: Literal['unavailable_state']
    reason: Literal['unrecognized_state']


Result_market_making_ordinary_order__Worker: TypeAlias = Union['Result_market_making_ordinary_order__WorkerValueArm1', 'Result_market_making_ordinary_order__WorkerValueArm2', 'Result_market_making_ordinary_order__WorkerValueArm3']


class StreamTaskResponseValueArm1_intentArm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_market_making_ordinary_order__PolicyMarketMaking'


class StreamTaskResponseValueArm1_intentArm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_market_making_ordinary_order__PartialPolicyMarketMaking'


class StreamTaskResponseValueArm1_intentArm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class StreamTaskResponseValueArm1(TypedDict):
    account_id: str
    contract_version: Literal[4]
    coordination: NotRequired['Result_market_making_ordinary_order__Coordination']
    intent: NotRequired[Union['StreamTaskResponseValueArm1_intentArm1', 'StreamTaskResponseValueArm1_intentArm2', 'StreamTaskResponseValueArm1_intentArm3']]
    observations: NotRequired['Result_market_making_ordinary_order__ExecutionObservations']
    operation: Literal['submit', 'read', 'stop']
    projection_issues: list['Result_market_making_ordinary_order__ProjectionIssue']
    references: 'Result_market_making_ordinary_order__References'
    request_key: str
    settlement: NotRequired['Result_market_making_ordinary_order__Settlement']
    stop: NotRequired['Result_market_making_ordinary_order__StopReceipt']
    submission: NotRequired['Result_market_making_ordinary_order__Submission']
    task: Literal['market_making']
    worker: NotRequired['Result_market_making_ordinary_order__Worker']


class StreamTaskResponseValueArm2_intentArm1(TypedDict):
    availability: Literal['available']
    terms: 'Result_market_making_ordinary_order__PolicyOrdinaryOrder'


class StreamTaskResponseValueArm2_intentArm2(TypedDict):
    availability: Literal['partial']
    terms: 'Result_market_making_ordinary_order__PartialPolicyOrdinaryOrder'


class StreamTaskResponseValueArm2_intentArm3(TypedDict):
    availability: Literal['not_reported', 'unreadable_record']


class StreamTaskResponseValueArm2(TypedDict):
    account_id: str
    contract_version: Literal[4]
    coordination: NotRequired['Result_market_making_ordinary_order__Coordination']
    intent: NotRequired[Union['StreamTaskResponseValueArm2_intentArm1', 'StreamTaskResponseValueArm2_intentArm2', 'StreamTaskResponseValueArm2_intentArm3']]
    observations: NotRequired['Result_market_making_ordinary_order__ExecutionObservations']
    operation: Literal['submit', 'read', 'stop']
    projection_issues: list['Result_market_making_ordinary_order__ProjectionIssue']
    references: 'Result_market_making_ordinary_order__References'
    request_key: str
    settlement: NotRequired['Result_market_making_ordinary_order__Settlement']
    stop: NotRequired['Result_market_making_ordinary_order__StopReceipt']
    submission: NotRequired['Result_market_making_ordinary_order__Submission']
    task: Literal['ordinary_order']
    worker: NotRequired['Result_market_making_ordinary_order__Worker']


StreamTaskResponse: TypeAlias = Union['StreamTaskResponseValueArm1', 'StreamTaskResponseValueArm2']


class StreamReceipt(TypedDict):
    contract_version: Literal[4]
    kind: Literal['snapshot']
    request: 'StreamTaskResponse'
