"""Coordinator for Milieu Labs AC integration."""
import logging
import asyncio
import threading
import time
import boto3
import uuid as _uuid
from botocore.exceptions import ClientError
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator


class _TokenExpiredError(Exception):
    """Cognito refresh token has expired – user must re-authenticate."""


from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.event import async_call_later
from .const import (
    DOMAIN,
    HUB_STALE_AFTER_S,
    HUB_SENSOR_BLOCKS,
    SCAN_INTERVAL,
    OFF_GRACE_S,
    STALE_REPORT_S,
    ClientId,
    MQTT_ENDPOINT, AWS_REGION, COGNITO_IDENTITY_POOL_ID, COGNITO_IDP,
)

_LOGGER = logging.getLogger(__name__)

_STATUS_TO_USER_MODE = {
    "ACTIVELY_COOLING": "USER_COOLING",
    "ACTIVELY_HEATING": "USER_HEATING",
}


def _deep_merge(base: dict, override: dict) -> dict:
    """Return base with override applied, merging nested dicts key by key."""
    merged = dict(base)
    for key, value in override.items():
        current = merged.get(key)
        if isinstance(value, dict) and isinstance(current, dict):
            value = _deep_merge(current, value)
        merged[key] = value
    return merged


def _leaves(tree: dict, path: tuple = ()):
    """Yield (path, value) for every non-dict value in a nested dict."""
    for key, value in tree.items():
        if isinstance(value, dict):
            yield from _leaves(value, (*path, key))
        else:
            yield (*path, key), value


class MilieulabsacCoordinator(DataUpdateCoordinator):
    """Coordinator to manage data updates."""

    def __init__(
        self,
        hass: HomeAssistant,
        hub_shadow_name: str,
        lvr_shadow_name: str,
        id_token: str,
        refresh_token: str,
        hub_name: str | None = None,
    ) -> None:
        """Initialize the coordinator."""
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            # State arrives by MQTT push, so this fetches nothing -- it exists
            # so entities re-evaluate availability on a timer. Without it a hub
            # that goes silent mid-run keeps its last value on display forever,
            # because nothing would ever ask the entity to render again.
            update_interval=SCAN_INTERVAL,
        )
        self.hub_shadow_name = hub_shadow_name
        self.lvr_shadow_name = lvr_shadow_name
        # Room name for this hub, from the properties API at config time.
        # Falls back to the tail of the shadow name so devices are still
        # distinguishable on entries created before this was stored.
        self.hub_name = hub_name or f"Hub {hub_shadow_name[-6:]}"
        self.id_token = id_token
        self.refresh_token = refresh_token

        # Zone temperature data keyed by zone ID
        self.zone_data: dict = {}
        # Head data keyed by head ID (e.g. HEAD_1) - carries userMode etc.
        # All zones share the same system-wide userMode; read via system_user_mode property.
        self.heads_data: dict = {}
        # System-level user settings from reported.Zone.user
        self.user_data: dict = {}        # Capabilities per userMode from reported.capabilities
        self.capabilities_data: dict = {}        # Hub shadow sensor readings (BME280, iAQ etc.)
        self.hub_shadow_data: dict = {}
        # Last full LVR reported state, kept for values with no dedicated store
        self.lvr_reported: dict = {}
        # Newest shadow-metadata timestamp seen on the hub shadow (epoch sec).
        # This is the device's own write time, NOT our receipt time -- a shadow
        # GET of a long-dead hub returns instantly with ancient content, so
        # stamping on arrival would make stale data look fresh.
        self.hub_last_written: float | None = None        # Callback set by climate platform to add new zone climate entities
        self._async_add_zone_climate_entities = None
        self._async_add_zone_number_entities = None
        self._known_zone_ids: set = set()
        # MQTT internals
        self._mqtt_connection = None
        self._shadow_client = None
        self._reconnecting: bool = False   # guard against concurrent reconnect coroutines
        self._shutting_down: bool = False  # set during teardown to suppress post-unload reconnects
        self._token_refresh_task = None    # background proactive token refresh
        # Serialises Cognito refreshes: reconnect and the 12 h refresh run in
        # separate executor threads and must not both spend the same token.
        self._token_lock = threading.Lock()
        # Monotonic time userMode last changed to off (see system_user_mode).
        self._off_since: float | None = None
        # Recent commands per field, oldest first, as (monotonic time, value).
        self._recent_commands: dict[tuple, list[tuple[float, object]]] = {}
        self._cancel_recheck = None

        _LOGGER.debug("Milieulabs Coordinator initialized")

    async def _async_update_data(self) -> dict:
        """Periodically re-fetch the shadow to catch state changes missed during MQTT gaps.

        All real-time updates arrive via MQTT push, but if the connection was
        down when the device changed state (e.g., turned on via the app during
        the daily SigV4 reconnect window), HA misses that delta and stays stuck
        at the last known state. Publishing get_shadow every SCAN_INTERVAL
        ensures HA self-corrects within a few minutes.
        """
        if self._shadow_client is not None:
            try:
                await self.hass.async_add_executor_job(self._get_shadow_sync)
            except Exception as err:
                _LOGGER.debug("Periodic get_shadow failed: %s", err)
        return {}

    def _get_shadow_sync(self) -> None:
        """Request both shadows; responses arrive in the get-accepted callbacks."""
        from awscrt import mqtt
        from awsiot import iotshadow
        for thing_name in (self.lvr_shadow_name, self.hub_shadow_name):
            self._shadow_client.publish_get_shadow(
                request=iotshadow.GetShadowRequest(thing_name=thing_name),
                qos=mqtt.QoS.AT_LEAST_ONCE,
            ).result(10)

    @property
    def hub_fresh(self) -> bool:
        """Whether the hub shadow has been written recently enough to trust.

        The hub keeps serving its last shadow forever after it dies, with no
        error and no availability flag -- ``Status.isOnline`` is itself part of
        that retained document and stays ``true``. One hub here was serving
        readings 80 days old, and the only reason it was caught is that its
        barometric pressure sat 19 hPa below every other room in the house.

        Six hours: healthy hubs report on change, not on a schedule, and were
        observed between 17 minutes and 2h47m apart, so this leaves headroom
        over the slowest normal case without letting a dead hub masquerade
        for long. Unknown timestamps are treated as fresh rather than hiding
        data we simply cannot date.
        """
        if self.hub_last_written is None:
            return True
        return (time.time() - self.hub_last_written) < HUB_STALE_AFTER_S

    @property
    def lvr_online(self) -> bool:
        """Whether the in-wall LVR is still reporting.

        The hub (dockable Wi-Fi head) and the LVR (in-wall base) fail
        independently. A hub can stay online and keep serving its last shadow
        while its LVR is dead, so the shadow answers with plausible values
        that are actually frozen -- indistinguishable from live ones.

        ``lastSeenUTC_s`` cannot be used to detect this: healthy units report
        epoch or months-old timestamps for it. ``online`` is the reliable flag.
        """
        return self.lvr_reported.get("online") is not False

    @property
    def hub_device_id(self) -> str | None:
        """Return the device registry ID of the hub device, or None if not yet registered."""
        from homeassistant.helpers import device_registry as dr
        registry = dr.async_get(self.hass)
        entry = registry.async_get_device_by_identifier(
            (DOMAIN, self.hub_shadow_name), self.config_entry.entry_id
        )
        return entry.id if entry else None

    @property
    def room_temperature(self) -> float | None:
        """Current room temperature.

        Prefers the hub's own BME280, which is the wall-mounted sensor the
        thermostat shows. Falls back to the LVR's control temperature (deci-C)
        for hubs that are undocked or not reporting.
        """
        temp = self.hub_shadow_data.get("temperature")
        if temp is not None:
            return round(float(temp), 1)
        raw = self.lvr_reported.get("controlTemperature_dC")
        if isinstance(raw, (int, float)) and raw:
            return round(raw / 10.0, 1)
        return None

    # ------------------------------------------------------------------
    # Zone temperature via AWS IoT Shadow / MQTT
    # ------------------------------------------------------------------

    async def async_setup_mqtt(self) -> None:
        """Connect to AWS IoT and subscribe to the LVR and hub shadows.

        Raises on any failure, leaving no connection behind, so the caller can
        retry. Raises _TokenExpiredError when the user must log in again.
        """
        if self._mqtt_connection is not None:
            _LOGGER.debug("MQTT already connected – skipping setup")
            return
        _LOGGER.debug(
            "Starting MQTT setup for LVR shadow: %s (endpoint: %s)",
            self.lvr_shadow_name,
            MQTT_ENDPOINT,
        )
        connection, shadow_client, lost = await self.hass.async_add_executor_job(
            self._setup_mqtt_sync
        )
        if self._shutting_down or lost.is_set():
            await self._async_disconnect(connection)
            if self._shutting_down:
                return
            raise ConnectionError("MQTT connection dropped during setup")

        self._mqtt_connection = connection
        self._shadow_client = shadow_client
        _LOGGER.info(
            "AWS IoT MQTT connected – subscribed to LVR shadow: %s",
            self.lvr_shadow_name,
        )
        if self._token_refresh_task is None or self._token_refresh_task.done():
            self._token_refresh_task = self.config_entry.async_create_background_task(
                self.hass,
                self._async_proactive_token_refresh(),
                "milieulabs_proactive_token_refresh",
            )

    async def async_teardown_mqtt(self) -> None:
        """Disconnect MQTT cleanly on unload."""
        self._shutting_down = True
        if self._token_refresh_task is not None:
            self._token_refresh_task.cancel()
            self._token_refresh_task = None
        if self._cancel_recheck is not None:
            self._cancel_recheck()
            self._cancel_recheck = None
        connection = self._mqtt_connection
        self._mqtt_connection = None
        self._shadow_client = None
        if connection is not None:
            await self._async_disconnect(connection)

    async def _async_disconnect(self, connection) -> None:
        """Close a connection, which also stops the SDK's own reconnect loop."""
        try:
            await self.hass.async_add_executor_job(
                lambda: connection.disconnect().result(10)
            )
        except Exception as err:
            _LOGGER.debug("Error disconnecting MQTT: %s", err)

    def _get_iot_credentials_sync(self) -> dict:
        """Refresh id_token if needed, then exchange for temporary AWS IoT credentials."""
        self._refresh_id_token_if_needed_sync()
        identity_client = boto3.client("cognito-identity", region_name=AWS_REGION)
        id_resp = identity_client.get_id(
            IdentityPoolId=COGNITO_IDENTITY_POOL_ID,
            Logins={COGNITO_IDP: self.id_token},
        )
        cred_resp = identity_client.get_credentials_for_identity(
            IdentityId=id_resp["IdentityId"],
            Logins={COGNITO_IDP: self.id_token},
        )
        return cred_resp["Credentials"]

    @staticmethod
    def _id_token_expires_in(id_token: str) -> float:
        """Return seconds until the JWT id_token expires (negative if already expired)."""
        import base64
        import json as _json
        import time

        try:
            # JWT is header.payload.signature — decode payload (no sig verification needed)
            payload_b64 = id_token.split(".")[1]
            # Add padding so base64 doesn't choke
            payload_b64 += "=" * (-len(payload_b64) % 4)
            payload = _json.loads(base64.urlsafe_b64decode(payload_b64))
            return float(payload["exp"]) - time.time()
        except Exception:
            return -1.0  # treat as expired on any parse failure

    def _refresh_id_token_if_needed_sync(self, force: bool = False) -> None:
        """Use the Cognito refresh token to obtain a fresh id_token.

        Called synchronously from the executor thread just before the IoT
        credential exchange so the id_token is always current.

        If the current id_token is still valid for more than TOKEN_REFRESH_MARGIN_S
        seconds, the Cognito call is skipped — this lets the integration survive
        a temporary Cognito outage as long as the existing token hasn't expired.

        Args:
            force: When True, always call Cognito regardless of remaining token
                   lifetime. Used by the proactive refresh task to ensure token
                   rotation fires on schedule even when the id_token is still valid.
        """
        with self._token_lock:
            self._refresh_id_token_locked(force)

    def _refresh_id_token_locked(self, force: bool) -> None:
        """Perform the refresh; the caller holds _token_lock."""
        TOKEN_REFRESH_MARGIN_S = 300  # refresh if less than 5 min remaining

        remaining = self._id_token_expires_in(self.id_token) if self.id_token else -1.0
        if not force and remaining > TOKEN_REFRESH_MARGIN_S:
            _LOGGER.debug(
                "Cognito id_token still valid for %.0f s – skipping refresh", remaining
            )
            return

        try:
            client = boto3.client("cognito-idp", region_name="us-east-1")
            response = client.initiate_auth(
                ClientId=ClientId,
                AuthFlow="REFRESH_TOKEN_AUTH",
                AuthParameters={"REFRESH_TOKEN": self.refresh_token},
            )
            auth_result = response["AuthenticationResult"]
            self.id_token = auth_result["IdToken"]
            new_refresh_token = auth_result.get("RefreshToken")
            refresh_token_rotated = (
                new_refresh_token is not None and new_refresh_token != self.refresh_token
            )
            if refresh_token_rotated:
                self.refresh_token = new_refresh_token
            _LOGGER.debug("Cognito id_token refreshed successfully")
            self._persist_tokens(refresh_token_rotated)
        except ClientError as err:
            error_code = err.response.get("Error", {}).get("Code", "")
            if error_code == "NotAuthorizedException":
                _LOGGER.warning(
                    "Cognito refresh token has expired or been revoked – re-authentication required"
                )
                raise _TokenExpiredError from err
            _LOGGER.error("Failed to refresh Cognito id_token: %s", err)
            raise
        except Exception as err:
            if remaining > 0:
                # Cognito unreachable but id_token still valid — proceed and log a warning
                _LOGGER.warning(
                    "Cognito unreachable (%.0f s until id_token expires) – using existing token: %s",
                    remaining, err,
                )
                return
            # Token already expired and Cognito is unreachable — nothing we can do
            _LOGGER.error(
                "Cognito unreachable and id_token has expired – cannot refresh: %s", err
            )
            raise

    async def _async_proactive_token_refresh(self) -> None:
        """Refresh Cognito tokens every 12 hours, independent of MQTT reconnects.

        The MQTT connection drops every ~24 hours (SigV4 expiry), which normally
        triggers a token refresh. But if the refresh token's TTL (configured in the
        Cognito user pool) is shorter than the gap between refreshes, or if MQTT
        reconnects are delayed, the refresh token expires and forces a full re-auth.
        Running a dedicated refresh every 12 hours ensures token rotation (if enabled
        on the pool) keeps the refresh token alive and detects expiry early.
        """
        REFRESH_INTERVAL_S = 12 * 3600  # 12 hours

        while not self._shutting_down:
            await asyncio.sleep(REFRESH_INTERVAL_S)
            if self._shutting_down:
                break
            _LOGGER.debug("Proactive token refresh: forcing Cognito token rotation")
            try:
                await self.hass.async_add_executor_job(
                    lambda: self._refresh_id_token_if_needed_sync(force=True)
                )
            except _TokenExpiredError:
                _LOGGER.warning(
                    "Proactive token refresh: Cognito refresh token expired – "
                    "triggering re-authentication"
                )
                if self.config_entry is not None:
                    self.config_entry.async_start_reauth(self.hass)
                return
            except Exception as err:
                _LOGGER.warning("Proactive token refresh failed (will retry in 12 h): %s", err)

    def _persist_tokens(self, refresh_token_rotated: bool) -> None:
        """Save the current id_token (and refresh_token if rotated) to the config entry.

        Called from the executor thread after a Cognito refresh, so the tokens
        survive integration reloads / HA restarts instead of only living on
        this coordinator instance.
        """
        if self.config_entry is None:
            return

        new_data = {**self.config_entry.data, "id_token": self.id_token}
        if refresh_token_rotated:
            new_data["refresh_token"] = self.refresh_token

        def _update_entry() -> None:
            self.hass.config_entries.async_update_entry(self.config_entry, data=new_data)

        self.hass.loop.call_soon_threadsafe(_update_entry)

    def _setup_mqtt_sync(self):
        """Synchronous MQTT / shadow setup – runs in HA executor thread.

        Returns (connection, shadow_client, lost). ``lost`` is set if the
        connection drops, so the caller can spot a drop that happened before it
        took ownership. On failure the connection is closed before raising.
        """
        from awscrt import auth, mqtt
        from awsiot import mqtt_connection_builder, iotshadow

        QOS = mqtt.QoS.AT_LEAST_ONCE

        creds = self._get_iot_credentials_sync()
        credentials_provider = auth.AwsCredentialsProvider.new_static(
            access_key_id=creds["AccessKeyId"],
            secret_access_key=creds["SecretKey"],
            session_token=creds["SessionToken"],
        )

        lost = threading.Event()

        def on_interrupted(connection, error, **kwargs) -> None:
            lost.set()
            self._from_mqtt_thread(self._on_connection_interrupted)(connection, error)

        connection = mqtt_connection_builder.websockets_with_default_aws_signing(
            endpoint=MQTT_ENDPOINT,
            region=AWS_REGION,
            credentials_provider=credentials_provider,
            client_id=f"ha-milieulabs-{_uuid.uuid4()}",
            on_connection_interrupted=on_interrupted,
            on_connection_resumed=self._on_connection_resumed,
            keep_alive_secs=30,
        )

        try:
            connect_future = connection.connect()
            connect_future.result(30)
            _LOGGER.debug("MQTT connected to %s", MQTT_ENDPOINT)

            shadow_client = iotshadow.IotShadowClient(connection)

            # Subscribe to shadow get/accepted
            get_accepted_future, _ = shadow_client.subscribe_to_get_shadow_accepted(
                request=iotshadow.GetShadowSubscriptionRequest(thing_name=self.lvr_shadow_name),
                qos=QOS,
                callback=self._from_mqtt_thread(self._on_shadow_response),
            )
            get_accepted_future.result(10)
            _LOGGER.debug("Subscribed to get_shadow_accepted for %s", self.lvr_shadow_name)

            # Subscribe to shadow get/rejected – tells us if the request failed
            get_rejected_future, _ = shadow_client.subscribe_to_get_shadow_rejected(
                request=iotshadow.GetShadowSubscriptionRequest(thing_name=self.lvr_shadow_name),
                qos=QOS,
                callback=self._from_mqtt_thread(self._on_shadow_rejected),
            )
            get_rejected_future.result(10)
            _LOGGER.debug("Subscribed to get_shadow_rejected for %s", self.lvr_shadow_name)

            # Subscribe to delta updates (desired != reported)
            update_delta_future, _ = shadow_client.subscribe_to_shadow_delta_updated_events(
                request=iotshadow.ShadowDeltaUpdatedSubscriptionRequest(thing_name=self.lvr_shadow_name),
                qos=QOS,
                callback=self._from_mqtt_thread(self._on_shadow_delta),
            )
            update_delta_future.result(10)
            _LOGGER.debug("Subscribed to shadow_delta_updated for %s", self.lvr_shadow_name)

            # Subscribe to update/accepted – fires whenever the shadow accepts any update
            # (both our desired publishes and device reported updates).
            update_accepted_future, _ = shadow_client.subscribe_to_update_shadow_accepted(
                request=iotshadow.UpdateShadowSubscriptionRequest(thing_name=self.lvr_shadow_name),
                qos=QOS,
                callback=self._from_mqtt_thread(self._on_shadow_updated),
            )
            update_accepted_future.result(10)
            _LOGGER.debug("Subscribed to update_shadow_accepted for %s", self.lvr_shadow_name)

            # Subscribe to update/rejected – fires when our desired-state publish is rejected.
            update_rejected_future, _ = shadow_client.subscribe_to_update_shadow_rejected(
                request=iotshadow.UpdateShadowSubscriptionRequest(thing_name=self.lvr_shadow_name),
                qos=QOS,
                callback=self._from_mqtt_thread(self._on_shadow_update_rejected),
            )
            update_rejected_future.result(10)
            _LOGGER.debug("Subscribed to update_shadow_rejected for %s", self.lvr_shadow_name)

            # Request the current LVR shadow state
            _LOGGER.debug("Publishing get_shadow request for %s", self.lvr_shadow_name)
            get_future = shadow_client.publish_get_shadow(
                request=iotshadow.GetShadowRequest(thing_name=self.lvr_shadow_name),
                qos=QOS,
            )
            get_future.result(10)
            _LOGGER.debug("get_shadow publish complete for %s", self.lvr_shadow_name)

            # ---- Hub shadow subscriptions ----
            hub_get_accepted_future, _ = shadow_client.subscribe_to_get_shadow_accepted(
                request=iotshadow.GetShadowSubscriptionRequest(thing_name=self.hub_shadow_name),
                qos=QOS,
                callback=self._from_mqtt_thread(self._on_hub_shadow_response),
            )
            hub_get_accepted_future.result(10)
            _LOGGER.debug("Subscribed to get_shadow_accepted for hub %s", self.hub_shadow_name)

            hub_update_accepted_future, _ = shadow_client.subscribe_to_update_shadow_accepted(
                request=iotshadow.UpdateShadowSubscriptionRequest(thing_name=self.hub_shadow_name),
                qos=QOS,
                callback=self._from_mqtt_thread(self._on_hub_shadow_updated),
            )
            hub_update_accepted_future.result(10)
            _LOGGER.debug("Subscribed to update_shadow_accepted for hub %s", self.hub_shadow_name)

            hub_delta_future, _ = shadow_client.subscribe_to_shadow_delta_updated_events(
                request=iotshadow.ShadowDeltaUpdatedSubscriptionRequest(thing_name=self.hub_shadow_name),
                qos=QOS,
                callback=self._from_mqtt_thread(self._on_hub_shadow_delta),
            )
            hub_delta_future.result(10)
            _LOGGER.debug("Subscribed to shadow_delta_updated for hub %s", self.hub_shadow_name)

            # Request the current hub shadow state
            _LOGGER.debug("Publishing get_shadow request for hub %s", self.hub_shadow_name)
            hub_get_future = shadow_client.publish_get_shadow(
                request=iotshadow.GetShadowRequest(thing_name=self.hub_shadow_name),
                qos=QOS,
            )
            hub_get_future.result(10)
            _LOGGER.debug("get_shadow publish complete for hub %s", self.hub_shadow_name)
        except Exception:
            try:
                connection.disconnect().result(10)
            except Exception as err:
                _LOGGER.debug("Error closing failed MQTT connection: %s", err)
            raise

        return connection, shadow_client, lost

    def _from_mqtt_thread(self, handler):
        """Wrap a handler so the SDK's thread runs it on the event loop.

        Coordinator state is only ever touched on the event loop, so entities
        never read it halfway through an update.
        """
        def forward(*args) -> None:
            try:
                self.hass.loop.call_soon_threadsafe(handler, *args)
            except RuntimeError as err:
                _LOGGER.debug("Event loop closed – dropping MQTT event: %s", err)

        return forward

    @callback
    def _on_connection_interrupted(self, connection, error) -> None:
        """Handle a dropped MQTT connection.

        AWS IoT WebSocket connections using SigV4 are forcibly closed after
        ~24 hours because the Cognito Identity credentials embedded in the
        original WebSocket URL expire.  The SDK's built-in reconnect loop
        cannot re-auth, so we do a full teardown + re-setup with fresh tokens.
        """
        if connection is not self._mqtt_connection:
            _LOGGER.debug("Ignoring interrupt from a connection no longer in use")
            return
        _LOGGER.debug(
            "MQTT connection interrupted (error=%s) – scheduling full reconnect", error
        )
        self._mqtt_connection = None
        self._shadow_client = None
        if self._reconnecting:
            return
        self._reconnecting = True
        self.hass.async_create_background_task(
            self._async_reconnect_mqtt(connection), "milieulabs_mqtt_reconnect"
        )

    def _on_connection_resumed(self, connection, return_code, session_present, **kwargs) -> None:
        """Fired if the SDK's own reconnect somehow succeeds (unexpected for SigV4)."""
        _LOGGER.info(
            "MQTT connection resumed (return_code=%s session_present=%s)",
            return_code, session_present,
        )

    async def _async_reconnect_mqtt(self, old_connection) -> None:
        """Re-establish MQTT with freshly refreshed credentials.

        Retries with exponential backoff (5 s → 15 s → 30 s → 60 s → 120 s)
        before giving up and triggering a full integration reload.
        Token expiry triggers re-auth immediately without retrying.
        """
        delays = [5, 15, 30, 60, 120]
        try:
            await self._async_disconnect(old_connection)
            for attempt, delay in enumerate(delays, start=1):
                if self._shutting_down:
                    _LOGGER.debug("Reconnect aborted – integration is shutting down")
                    return
                _LOGGER.info(
                    "MQTT reconnect attempt %d/%d – waiting %d s...",
                    attempt, len(delays), delay,
                )
                await asyncio.sleep(delay)
                if self._shutting_down:
                    _LOGGER.debug("Reconnect aborted – integration is shutting down")
                    return
                try:
                    await self.async_setup_mqtt()
                    if self._shutting_down:
                        return
                    _LOGGER.info("MQTT reconnected successfully (attempt %d)", attempt)
                    return
                except _TokenExpiredError:
                    _LOGGER.warning(
                        "Cognito refresh token expired during MQTT reconnect – triggering re-authentication"
                    )
                    if self.config_entry is not None:
                        self.config_entry.async_start_reauth(self.hass)
                    return
                except Exception as err:
                    _LOGGER.warning(
                        "MQTT reconnect attempt %d/%d failed: %s",
                        attempt, len(delays), err,
                    )

            _LOGGER.error("MQTT reconnect failed after %d attempts – scheduling full integration reload", len(delays))
            if not self._shutting_down:
                self.hass.config_entries.async_schedule_reload(self.config_entry.entry_id)
        finally:
            self._reconnecting = False

    # Shadow callbacks (forwarded to the event loop by _from_mqtt_thread)

    def _on_shadow_response(self, response) -> None:
        """Handle GetShadow accepted response – contains the full reported state."""
        try:
            _LOGGER.debug("Shadow GET accepted callback fired for %s", self.lvr_shadow_name)
            if response is None:
                _LOGGER.warning("Shadow response is None for %s", self.lvr_shadow_name)
                return
            if response.state is None:
                _LOGGER.warning("Shadow response.state is None for %s – shadow may be empty", self.lvr_shadow_name)
                return
            reported = response.state.reported or {}
            _LOGGER.debug("Shadow reported state for %s: %s", self.lvr_shadow_name, reported)

            # The device may not have echoed its applied state back into
            # `reported` yet, so `desired` is the more recent intent. Merge the
            # two so entities never briefly show the stale value.
            self._process_zone_state(_deep_merge(reported, response.state.desired or {}))
        except Exception as err:
            _LOGGER.error("Error processing shadow response: %s", err, exc_info=True)

    def _on_shadow_rejected(self, error) -> None:
        """Handle GetShadow rejected – logs reason so we know why no data arrives."""
        _LOGGER.error(
            "Shadow GET rejected for %s – code=%s message=%s",
            self.lvr_shadow_name,
            getattr(error, "code", "?"),
            getattr(error, "message", "?"),
        )

    def _on_shadow_updated(self, response) -> None:
        """Handle update_shadow_accepted – fired for any accepted shadow update.

        Our own commands come back here with only state.desired set. That shows
        the cloud recorded the command, not that the unit acted on it; this
        device does not reliably publish `reported` after applying one.
        """
        try:
            _LOGGER.debug("Shadow update_accepted callback fired for %s", self.lvr_shadow_name)
            if response is None or response.state is None:
                return

            reported = response.state.reported
            if reported:
                _LOGGER.debug(
                    "Shadow update_accepted reported keys for %s: %s",
                    self.lvr_shadow_name, list(reported.keys()),
                )
                self._process_zone_state(reported)
            else:
                desired = response.state.desired
                if desired:
                    _LOGGER.debug(
                        "Shadow update_accepted (desired-only) for %s: keys=%s",
                        self.lvr_shadow_name, list(desired.keys()),
                    )
                    self._process_zone_state(desired)
                else:
                    _LOGGER.debug(
                        "update_shadow_accepted had no reported or desired state for %s",
                        self.lvr_shadow_name,
                    )
        except Exception as err:
            _LOGGER.error("Error processing shadow update: %s", err, exc_info=True)

    def _on_shadow_update_rejected(self, error) -> None:
        """Handle update_shadow_rejected – fired when a desired-state publish is rejected."""
        _LOGGER.error(
            "Shadow UPDATE rejected for %s – code=%s message=%s",
            self.lvr_shadow_name,
            getattr(error, "code", "?"),
            getattr(error, "message", "?"),
        )

    def _on_shadow_delta(self, delta) -> None:
        """Handle shadow delta update – partial desired/reported diff."""
        try:
            _LOGGER.debug("Shadow delta callback fired for %s", self.lvr_shadow_name)
            if delta is None or delta.state is None:
                _LOGGER.debug("Shadow delta is empty for %s", self.lvr_shadow_name)
                return
            _LOGGER.debug("Shadow delta state for %s: %s", self.lvr_shadow_name, delta.state)
            self._process_zone_state(delta.state)
        except Exception as err:
            _LOGGER.error("Error processing shadow delta: %s", err, exc_info=True)

    # Hub shadow callbacks

    @staticmethod
    def _newest_metadata_timestamp(metadata) -> float | None:
        """Deepest-nested newest ``timestamp`` in a shadow metadata tree."""
        newest: float | None = None

        def walk(node) -> None:
            nonlocal newest
            if isinstance(node, dict):
                ts = node.get("timestamp")
                if isinstance(ts, (int, float)) and (newest is None or ts > newest):
                    newest = float(ts)
                for value in node.values():
                    walk(value)

        walk(metadata)
        return newest

    def _record_hub_write_time(self, response) -> None:
        """Track when the hub itself last wrote, from the shadow metadata."""
        metadata = getattr(response, "metadata", None)
        reported_meta = getattr(metadata, "reported", None) if metadata else None
        if not reported_meta:
            return
        newest = None
        for block in HUB_SENSOR_BLOCKS:
            ts = self._newest_metadata_timestamp(reported_meta.get(block))
            if ts is not None and (newest is None or ts > newest):
                newest = ts
        if newest is not None:
            self.hub_last_written = newest

    def _on_hub_shadow_response(self, response) -> None:
        """Handle GetShadow accepted for the hub shadow."""
        try:
            if response is None or response.state is None:
                return
            self._record_hub_write_time(response)
            reported = response.state.reported or {}
            _LOGGER.debug("Hub shadow GET reported keys: %s", list(reported.keys()))
            self._process_hub_state(reported)
        except Exception as err:
            _LOGGER.error("Error processing hub shadow response: %s", err, exc_info=True)

    def _on_hub_shadow_updated(self, response) -> None:
        """Handle update_shadow_accepted for the hub shadow."""
        try:
            if response is None or response.state is None:
                return
            self._record_hub_write_time(response)
            reported = response.state.reported
            if not reported:
                return
            _LOGGER.debug("Hub shadow update_accepted keys: %s", list(reported.keys()))
            self._process_hub_state(reported)
        except Exception as err:
            _LOGGER.error("Error processing hub shadow update: %s", err, exc_info=True)

    def _on_hub_shadow_delta(self, delta) -> None:
        """Handle shadow delta for the hub shadow."""
        try:
            if delta is None or delta.state is None:
                return
            _LOGGER.debug("Hub shadow delta keys: %s", list(delta.state.keys()))
            self._process_hub_state(delta.state)
        except Exception as err:
            _LOGGER.error("Error processing hub shadow delta: %s", err, exc_info=True)

    def _process_hub_state(self, reported: dict) -> None:
        """Parse BME280 and iAQ readings from the hub shadow reported state."""
        updated = False

        bme = reported.get("BME280")
        if isinstance(bme, dict):
            if "Humidity" in bme:
                self.hub_shadow_data["humidity"] = bme["Humidity"]
                updated = True
            if "Pressure" in bme:
                self.hub_shadow_data["pressure"] = bme["Pressure"]
                updated = True
            if "Temperature" in bme:
                self.hub_shadow_data["temperature"] = bme["Temperature"]
                updated = True

        iaq = reported.get("iAQ")
        if isinstance(iaq, dict):
            if "CO2" in iaq:
                self.hub_shadow_data["co2"] = iaq["CO2"]
                updated = True
            if "VOC" in iaq:
                self.hub_shadow_data["voc"] = iaq["VOC"]
                updated = True
            if "AirQualityIndex" in iaq:
                self.hub_shadow_data["air_quality_index"] = iaq["AirQualityIndex"]
                updated = True

        # Ambient light (Renesas ISL29023).
        light = reported.get("ISL29023")
        if isinstance(light, dict) and "Luminosity" in light:
            self.hub_shadow_data["illuminance"] = light["Luminosity"]
            updated = True

        # Wi-Fi signal — diagnostic.
        wifi = reported.get("WiFiManager")
        if isinstance(wifi, dict) and "RSSI" in wifi:
            self.hub_shadow_data["wifi_rssi"] = wifi["RSSI"]
            updated = True

        # Battery gauge — the shadow reports millivolts.
        gauge = reported.get("GASGAUGE")
        if isinstance(gauge, dict) and "Voltage" in gauge:
            self.hub_shadow_data["battery_voltage"] = gauge["Voltage"] / 1000.0
            updated = True

        # NTC thermal array — HotSideTemp is the board's own hot side, which
        # runs well above ambient (the gradient the BME280 reading corrects for).
        # Diagnostic only. Gate on Status so an errored block is not published.
        ntc = reported.get("NTC")
        if isinstance(ntc, dict) and ntc.get("Status") == 0 and "HotSideTemp" in ntc:
            self.hub_shadow_data["board_hot_temp"] = ntc["HotSideTemp"]
            updated = True

        if updated:
            _LOGGER.debug(
                "Hub shadow data updated: humidity=%s pressure=%s co2=%s",
                self.hub_shadow_data.get("humidity"),
                self.hub_shadow_data.get("pressure"),
                self.hub_shadow_data.get("co2"),
            )
            self.async_update_listeners()

    def _process_zone_state(self, reported: dict) -> None:
        """Merge an LVR shadow update into local state and notify entities."""
        reported = self._without_stale_reports(reported)
        if isinstance(reported, dict):
            # Partial updates may carry only some keys of a nested block, so
            # merge blocks rather than replacing them (live.on would be lost).
            self.lvr_reported = _deep_merge(self.lvr_reported, reported)
        _LOGGER.debug(
            "Processing zone state for %s – top-level keys: %s",
            self.lvr_shadow_name,
            list(reported.keys()) if isinstance(reported, dict) else type(reported),
        )

        # Shadow structure:
        #   reported['Zone']['zones']          – zone config: name, sensor ID, state, head
        #   reported['Zone']['heads']          – head config: userMode, setpoints
        #   reported['ZoneStatus']['sensors']  – live sensor readings: roomTemp in deci-°C
        zone_config  = reported.get("Zone", {})
        zone_status  = reported.get("ZoneStatus", {})
        zones_dict   = zone_config.get("zones", {})
        heads_dict   = zone_config.get("heads", {})
        sensors_dict = zone_status.get("sensors", {})
        user_dict         = reported.get("user", {})  # top-level in shadow, not under Zone
        capabilities_dict = reported.get("capabilities", {})

        # Merge incoming capabilities
        if isinstance(capabilities_dict, dict) and capabilities_dict:
            self.capabilities_data = {**self.capabilities_data, **capabilities_dict}
            _LOGGER.debug(
                "Merged capabilities for %s: %s",
                self.lvr_shadow_name, list(capabilities_dict.keys()),
            )

        # Merge incoming system user settings (Zone.user)
        if isinstance(user_dict, dict) and user_dict:
            if user_dict.get("userMode") == "USER_OFF" and self.user_data.get(
                "userMode"
            ) not in (None, "USER_OFF"):
                self._off_since = time.monotonic()
            self.user_data = {**self.user_data, **user_dict}
            _LOGGER.debug(
                "Merged Zone.user settings for %s: %s",
                self.lvr_shadow_name, list(user_dict.keys()),
            )

        # Merge any incoming head data into the shared heads_data store
        for head_id, head_info in heads_dict.items():
            if isinstance(head_info, dict):
                self.heads_data[head_id] = {
                    **self.heads_data.get(head_id, {}),
                    **head_info,
                }

        # Sentinel used when a sensor slot is empty / not connected
        INVALID_TEMP_THRESHOLD = 1000  # deci-°C (= 100 °C – clearly unreal)

        def _resolve_temp(sensor_id: str) -> float | None:
            """Look up roomTemp for a sensor; returns °C or None."""
            sensor_data = sensors_dict.get(sensor_id, {})
            if not sensor_data:
                return None
            raw_temp = sensor_data.get("roomTemp")
            if raw_temp is None:
                return None
            if raw_temp < INVALID_TEMP_THRESHOLD:
                return round(raw_temp / 10.0, 1)
            return None  # invalid sentinel (e.g. 7405)

        new_zone_ids = []

        if zones_dict:
            # Full update – rebuild zone_data from Zone.zones + ZoneStatus.sensors
            _LOGGER.debug(
                "Found %d zone(s) and %d sensor(s) for %s",
                len(zones_dict), len(sensors_dict), self.lvr_shadow_name,
            )
            for zone_id, zone_info in zones_dict.items():
                if not isinstance(zone_info, dict):
                    _LOGGER.debug("Zone %s is not a dict – skipping", zone_id)
                    continue

                # Preserve previously known values for fields absent in a partial update
                existing   = self.zone_data.get(zone_id, {})
                zone_name  = zone_info.get("name") or existing.get("name") or zone_id
                sensor_id  = zone_info.get("sensor", "") or existing.get("sensor_id", "")
                # Only overwrite zone_state if the incoming payload explicitly includes it
                zone_state = zone_info.get("state") or existing.get("zone_state", "UNKNOWN")

                # If this partial update has no sensor readings, keep the
                # temperature we already have rather than overwriting with None.
                temperature = _resolve_temp(sensor_id)
                if temperature is None and not sensors_dict:
                    temperature = existing.get("temperature")

                # Merge incoming zone_info on top of existing raw so fields
                # absent from a partial update (e.g. setpoints) are not lost.
                merged_raw = {**existing.get("raw", {}), **zone_info}

                _LOGGER.debug(
                    "Zone %s ('%s'): sensor=%s temp=%s state=%s",
                    zone_id, zone_name, sensor_id, temperature, zone_state,
                )

                self.zone_data[zone_id] = {
                    "name": zone_name,
                    "temperature": temperature,
                    "sensor_id": sensor_id,
                    "zone_state": zone_state,
                    "raw": merged_raw,
                }

                if zone_id not in self._known_zone_ids:
                    self._known_zone_ids.add(zone_id)
                    new_zone_ids.append(zone_id)
                    _LOGGER.info(
                        "Discovered new zone: id=%s name='%s' sensor=%s temp=%s state=%s",
                        zone_id, zone_name, sensor_id, temperature, zone_state,
                    )

        elif sensors_dict and self.zone_data:
            # Partial update – only ZoneStatus arrived (e.g. a live temperature push).
            # Patch temperatures for all already-known zones.
            _LOGGER.debug(
                "Partial update: no Zone.zones, patching temperatures for %d known zone(s)",
                len(self.zone_data),
            )
            for zone_id, existing in self.zone_data.items():
                sensor_id = existing.get("sensor_id", "")
                temperature = _resolve_temp(sensor_id)
                if temperature is not None:
                    existing["temperature"] = temperature
                    _LOGGER.debug(
                        "Patched temperature for zone %s ('%s'): %.1f°C",
                        zone_id, existing.get("name", zone_id), temperature,
                    )

        _LOGGER.debug(
            "Zone state processing complete: %d known zone(s), %d new, for %s",
            len(self.zone_data), len(new_zone_ids), self.lvr_shadow_name,
        )

        # Always notify: live, online, temperatureControlStatus and
        # controlTemperature_dC all feed entities and can arrive on their own.
        self._notify_zones(new_zone_ids)

    @callback
    def _notify_zones(self, new_zone_ids: list) -> None:
        """Create climate entities for newly discovered zones and refresh existing ones."""
        _LOGGER.debug(
            "_notify_zones called: %d new zone(s), climate callback present=%s",
            len(new_zone_ids),
            self._async_add_zone_climate_entities is not None,
        )
        if new_zone_ids and self._async_add_zone_climate_entities is not None:
            from .climate import MilieuACZoneClimate
            new_entities = [
                MilieuACZoneClimate(self, zone_id)
                for zone_id in new_zone_ids
            ]
            self._async_add_zone_climate_entities(new_entities, True)
            _LOGGER.info(
                "Registered %d new zone climate entity(ies): %s",
                len(new_entities),
                [e.name for e in new_entities],
            )
        elif new_zone_ids and self._async_add_zone_climate_entities is None:
            _LOGGER.debug(
                "Climate callback not registered yet for zone(s) %s – "
                "entities will be created when climate platform sets up",
                new_zone_ids,
            )

        if new_zone_ids and self._async_add_zone_number_entities is not None:
            from .number import MilieuACZoneSetpoint, SETPOINT_CONFIGS
            new_number_entities = [
                MilieuACZoneSetpoint(self, zone_id, key)
                for zone_id in new_zone_ids
                for key in SETPOINT_CONFIGS
            ]
            self._async_add_zone_number_entities(new_number_entities, True)
            _LOGGER.info(
                "Registered %d new zone setpoint number entity(ies) for zone(s): %s",
                len(new_number_entities),
                new_zone_ids,
            )
        elif new_zone_ids and self._async_add_zone_number_entities is None:
            _LOGGER.debug(
                "Number callback not registered yet for zone(s) %s – "
                "entities will be created when number platform sets up",
                new_zone_ids,
            )

        # Notify all existing zone climate entities to refresh state
        self.async_update_listeners()

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    def _without_stale_reports(self, state: dict) -> dict:
        """Drop values from a command that a newer one has already replaced.

        The unit takes a few seconds to report each command, so after two quick
        changes the report of the first would undo the second. Only values we
        sent ourselves are dropped; a change made elsewhere goes through.
        """
        cutoff = time.monotonic() - STALE_REPORT_S
        self._recent_commands = {
            path: recent
            for path, commands in self._recent_commands.items()
            if (recent := [c for c in commands if c[0] > cutoff])
        }
        stale = {
            path
            for path, value in _leaves(state)
            if (commands := self._recent_commands.get(path))
            and value != commands[-1][1]
            and any(value == sent for _, sent in commands[:-1])
        }
        if not stale:
            return state
        _LOGGER.debug("Ignoring late reports of replaced commands: %s", stale)

        # Someone may really have changed it back, so check once this settles.
        if self._cancel_recheck is None:
            self._cancel_recheck = async_call_later(
                self.hass, STALE_REPORT_S, self._async_recheck
            )

        def prune(tree: dict, path: tuple = ()) -> dict:
            return {
                key: prune(value, (*path, key)) if isinstance(value, dict) else value
                for key, value in tree.items()
                if (*path, key) not in stale
            }

        return prune(state)

    async def _async_recheck(self, _now) -> None:
        self._cancel_recheck = None
        await self.async_refresh()

    async def _async_publish_desired(self, desired: dict) -> None:
        """Write to the LVR shadow's desired state and wait for the publish ACK."""
        now = time.monotonic()
        for path, value in _leaves(desired):
            self._recent_commands.setdefault(path, []).append((now, value))

        def publish_sync() -> None:
            from awscrt import mqtt
            from awsiot import iotshadow

            if self._shadow_client is None:
                raise HomeAssistantError("Not connected to Milieu Labs")

            self._shadow_client.publish_update_shadow(
                request=iotshadow.UpdateShadowRequest(
                    thing_name=self.lvr_shadow_name,
                    state=iotshadow.ShadowState(desired=desired),
                ),
                qos=mqtt.QoS.AT_LEAST_ONCE,
            ).result(10)

        await self.hass.async_add_executor_job(publish_sync)
        _LOGGER.debug("Published to %s: %s", self.lvr_shadow_name, desired)

    async def async_publish_zone(self, zone_id: str, fields: dict) -> None:
        """Publish raw zone fields, e.g. ``{'state': 'OFF'}``, and apply them locally."""
        await self._async_publish_desired({"Zone": {"zones": {zone_id: fields}}})

        zone = self.zone_data.get(zone_id)
        if zone is not None:
            if "state" in fields:
                zone["zone_state"] = fields["state"]
            zone.setdefault("raw", {}).update(fields)
        self.async_update_listeners()

    @property
    def system_user_mode(self) -> str:
        """Return the system-wide userMode the unit is actually running in.

        Prefers user.userMode, falling back to the first head's userMode. Both
        only hold the last cloud-commanded mode and are not updated by the
        physical remote or a local timer, so when they say off but live.on says
        the unit is running, infer the mode from temperatureControlStatus.
        """
        mode = self.user_data.get("userMode")
        if mode is None:
            mode = next(
                (
                    head["userMode"]
                    for head in self.heads_data.values()
                    if isinstance(head, dict) and "userMode" in head
                ),
                "",
            )
        if mode != "USER_OFF":
            return mode
        # live.on lags an OFF, whoever sent it; without this grace period the
        # entity would bounce back on until the unit reports that it stopped.
        if (
            self._off_since is not None
            and time.monotonic() - self._off_since < OFF_GRACE_S
        ):
            return mode
        live = self.lvr_reported.get("live")
        if isinstance(live, dict) and live.get("on"):
            status = self.lvr_reported.get("temperatureControlStatus")
            return _STATUS_TO_USER_MODE.get(status, mode)
        return mode

    async def async_publish_user_settings(self, fields: dict) -> None:
        """Publish raw system fields, e.g. ``{'userSetCoolSetPoint_dC': 240}``.

        A userMode change also goes to every head, in the same message so the
        unit never sees the two disagree.
        """
        desired: dict = {"user": fields}
        user_mode = fields.get("userMode")
        if user_mode is not None and self.heads_data:
            desired["Zone"] = {
                "heads": {head_id: {"userMode": user_mode} for head_id in self.heads_data}
            }
        await self._async_publish_desired(desired)

        self.user_data.update(fields)
        if user_mode is not None:
            for head in self.heads_data.values():
                head["userMode"] = user_mode
            self._off_since = time.monotonic() if user_mode == "USER_OFF" else None
        self.async_update_listeners()
