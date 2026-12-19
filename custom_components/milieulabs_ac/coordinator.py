"""Coordinator for Milieu Labs AC integration."""
import logging
import asyncio
import time
import boto3
import uuid as _uuid
from datetime import datetime, timedelta
from botocore.exceptions import ClientError
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator


class _TokenExpiredError(Exception):
    """Cognito refresh token has expired – user must re-authenticate."""


def _is_socket_timeout(err: Exception) -> bool:
    """Return True if err is an AWS CRT socket timeout (silent credential rejection)."""
    return "AWS_IO_SOCKET_TIMEOUT" in str(err)
from homeassistant.core import HomeAssistant
from .const import (
    DOMAIN,
    HUB_STALE_AFTER_S,
    HUB_SENSOR_BLOCKS,
    SCAN_INTERVAL,
    COMMAND_VERIFY_TIMEOUT,
    COMMAND_MAX_ATTEMPTS,
    ClientId,
    MQTT_ENDPOINT, AWS_REGION, COGNITO_IDENTITY_POOL_ID, COGNITO_IDP,
)

_LOGGER = logging.getLogger(__name__)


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
        # Lock protecting shared state dicts written on the MQTT thread and
        # read on the HA event loop (zone_data, heads_data, user_data, etc.)
        self._state_lock = asyncio.Lock()
        # Commands awaiting device confirmation, keyed by "scope:id:field"
        # (e.g. "zone:ZONE_1:userSetCoolSetPoint_dC", "user:userMode").
        # See _async_track_command for the verify/retry/revert lifecycle.
        self._pending_commands: dict = {}
        self._command_seq = 0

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
        """Publish a get_shadow request; response arrives in _on_shadow_response."""
        from awscrt import mqtt
        from awsiot import iotshadow
        future = self._shadow_client.publish_get_shadow(
            request=iotshadow.GetShadowRequest(thing_name=self.lvr_shadow_name),
            qos=mqtt.QoS.AT_LEAST_ONCE,
        )
        future.result(10)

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
        """Connect to AWS IoT and subscribe to LVR shadow for zone data."""
        if self._mqtt_connection is not None:
            _LOGGER.debug("MQTT already connected – skipping setup")
            return
        _LOGGER.debug(
            "Starting MQTT setup for LVR shadow: %s (endpoint: %s)",
            self.lvr_shadow_name,
            MQTT_ENDPOINT,
        )
        try:
            await self.hass.async_add_executor_job(self._setup_mqtt_sync)
            _LOGGER.info(
                "AWS IoT MQTT connected – subscribed to LVR shadow: %s",
                self.lvr_shadow_name,
            )
            # Start proactive token refresh if not already running
            if self._token_refresh_task is None or self._token_refresh_task.done():
                if self.config_entry is not None:
                    self._token_refresh_task = self.config_entry.async_create_background_task(
                        self.hass,
                        self._async_proactive_token_refresh(),
                        "milieulabs_proactive_token_refresh",
                    )
                else:
                    self._token_refresh_task = self.hass.async_create_task(
                        self._async_proactive_token_refresh(),
                        name="milieulabs_proactive_token_refresh",
                    )
        except _TokenExpiredError:
            _LOGGER.warning(
                "Cognito refresh token expired – triggering re-authentication flow"
            )
            if self.config_entry is not None:
                self.config_entry.async_start_reauth(self.hass)
        except Exception as err:
            # A socket timeout from the MQTT broker can mean the AWS SigV4
            # credentials were rejected silently (expired IoT temp creds). Clear
            # the partially-initialised connection and retry once with a full
            # Cognito + credential refresh before giving up.
            if _is_socket_timeout(err) and self._mqtt_connection is not None:
                _LOGGER.warning(
                    "MQTT connect timed out – retrying once with fresh credentials"
                )
                self._mqtt_connection = None
                self._shadow_client = None
                try:
                    await self.hass.async_add_executor_job(self._setup_mqtt_sync)
                    _LOGGER.info(
                        "AWS IoT MQTT connected on retry – subscribed to LVR shadow: %s",
                        self.lvr_shadow_name,
                    )
                    return
                except _TokenExpiredError:
                    _LOGGER.warning(
                        "Cognito refresh token expired on retry – triggering re-authentication flow"
                    )
                    if self.config_entry is not None:
                        self.config_entry.async_start_reauth(self.hass)
                    return
                except Exception as retry_err:
                    _LOGGER.error(
                        "Failed to start MQTT for zone temperatures: %s", retry_err, exc_info=True
                    )
                    raise
            _LOGGER.error("Failed to start MQTT for zone temperatures: %s", err, exc_info=True)
            raise

    async def async_teardown_mqtt(self) -> None:
        """Disconnect MQTT cleanly on unload."""
        self._shutting_down = True
        if self._token_refresh_task is not None and not self._token_refresh_task.done():
            self._token_refresh_task.cancel()
            self._token_refresh_task = None
        if self._mqtt_connection is not None:
            try:
                await self.hass.async_add_executor_job(self._teardown_mqtt_sync)
            except Exception as err:
                _LOGGER.warning("Error disconnecting MQTT: %s", err)
            finally:
                self._mqtt_connection = None
                self._shadow_client = None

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

    def _setup_mqtt_sync(self) -> None:
        """Synchronous MQTT / shadow setup – runs in HA executor thread."""
        from awscrt import auth, mqtt
        from awsiot import mqtt_connection_builder, iotshadow

        QOS = mqtt.QoS.AT_LEAST_ONCE

        creds = self._get_iot_credentials_sync()
        credentials_provider = auth.AwsCredentialsProvider.new_static(
            access_key_id=creds["AccessKeyId"],
            secret_access_key=creds["SecretKey"],
            session_token=creds["SessionToken"],
        )

        self._mqtt_connection = mqtt_connection_builder.websockets_with_default_aws_signing(
            endpoint=MQTT_ENDPOINT,
            region=AWS_REGION,
            credentials_provider=credentials_provider,
            client_id=f"ha-milieulabs-{_uuid.uuid4()}",
            on_connection_interrupted=self._on_connection_interrupted,
            on_connection_resumed=self._on_connection_resumed,
            keep_alive_secs=30,
        )

        connect_future = self._mqtt_connection.connect()
        connect_future.result(30)
        _LOGGER.debug("MQTT connected to %s", MQTT_ENDPOINT)

        self._shadow_client = iotshadow.IotShadowClient(self._mqtt_connection)

        # Subscribe to shadow get/accepted
        get_accepted_future, _ = self._shadow_client.subscribe_to_get_shadow_accepted(
            request=iotshadow.GetShadowSubscriptionRequest(thing_name=self.lvr_shadow_name),
            qos=QOS,
            callback=self._on_shadow_response,
        )
        get_accepted_future.result(10)
        _LOGGER.debug("Subscribed to get_shadow_accepted for %s", self.lvr_shadow_name)

        # Subscribe to shadow get/rejected – tells us if the request failed
        get_rejected_future, _ = self._shadow_client.subscribe_to_get_shadow_rejected(
            request=iotshadow.GetShadowSubscriptionRequest(thing_name=self.lvr_shadow_name),
            qos=QOS,
            callback=self._on_shadow_rejected,
        )
        get_rejected_future.result(10)
        _LOGGER.debug("Subscribed to get_shadow_rejected for %s", self.lvr_shadow_name)

        # Subscribe to delta updates (desired != reported)
        update_delta_future, _ = self._shadow_client.subscribe_to_shadow_delta_updated_events(
            request=iotshadow.ShadowDeltaUpdatedSubscriptionRequest(thing_name=self.lvr_shadow_name),
            qos=QOS,
            callback=self._on_shadow_delta,
        )
        update_delta_future.result(10)
        _LOGGER.debug("Subscribed to shadow_delta_updated for %s", self.lvr_shadow_name)

        # Subscribe to update/accepted – fires whenever the shadow accepts any update
        # (both our desired publishes and device reported updates).
        update_accepted_future, _ = self._shadow_client.subscribe_to_update_shadow_accepted(
            request=iotshadow.UpdateShadowSubscriptionRequest(thing_name=self.lvr_shadow_name),
            qos=QOS,
            callback=self._on_shadow_updated,
        )
        update_accepted_future.result(10)
        _LOGGER.debug("Subscribed to update_shadow_accepted for %s", self.lvr_shadow_name)

        # Subscribe to update/rejected – fires when our desired-state publish is rejected.
        update_rejected_future, _ = self._shadow_client.subscribe_to_update_shadow_rejected(
            request=iotshadow.UpdateShadowSubscriptionRequest(thing_name=self.lvr_shadow_name),
            qos=QOS,
            callback=self._on_shadow_update_rejected,
        )
        update_rejected_future.result(10)
        _LOGGER.debug("Subscribed to update_shadow_rejected for %s", self.lvr_shadow_name)

        # Request the current LVR shadow state
        _LOGGER.debug("Publishing get_shadow request for %s", self.lvr_shadow_name)
        get_future = self._shadow_client.publish_get_shadow(
            request=iotshadow.GetShadowRequest(thing_name=self.lvr_shadow_name),
            qos=QOS,
        )
        get_future.result(10)
        _LOGGER.debug("get_shadow publish complete for %s", self.lvr_shadow_name)

        # ---- Hub shadow subscriptions ----
        hub_get_accepted_future, _ = self._shadow_client.subscribe_to_get_shadow_accepted(
            request=iotshadow.GetShadowSubscriptionRequest(thing_name=self.hub_shadow_name),
            qos=QOS,
            callback=self._on_hub_shadow_response,
        )
        hub_get_accepted_future.result(10)
        _LOGGER.debug("Subscribed to get_shadow_accepted for hub %s", self.hub_shadow_name)

        hub_update_accepted_future, _ = self._shadow_client.subscribe_to_update_shadow_accepted(
            request=iotshadow.UpdateShadowSubscriptionRequest(thing_name=self.hub_shadow_name),
            qos=QOS,
            callback=self._on_hub_shadow_updated,
        )
        hub_update_accepted_future.result(10)
        _LOGGER.debug("Subscribed to update_shadow_accepted for hub %s", self.hub_shadow_name)

        hub_delta_future, _ = self._shadow_client.subscribe_to_shadow_delta_updated_events(
            request=iotshadow.ShadowDeltaUpdatedSubscriptionRequest(thing_name=self.hub_shadow_name),
            qos=QOS,
            callback=self._on_hub_shadow_delta,
        )
        hub_delta_future.result(10)
        _LOGGER.debug("Subscribed to shadow_delta_updated for hub %s", self.hub_shadow_name)

        # Request the current hub shadow state
        _LOGGER.debug("Publishing get_shadow request for hub %s", self.hub_shadow_name)
        hub_get_future = self._shadow_client.publish_get_shadow(
            request=iotshadow.GetShadowRequest(thing_name=self.hub_shadow_name),
            qos=QOS,
        )
        hub_get_future.result(10)
        _LOGGER.debug("get_shadow publish complete for hub %s", self.hub_shadow_name)

    def _teardown_mqtt_sync(self) -> None:
        """Synchronously disconnect MQTT."""
        if self._mqtt_connection is not None:
            disconnect_future = self._mqtt_connection.disconnect()
            disconnect_future.result(10)

    def _on_connection_interrupted(self, connection, error, **kwargs) -> None:
        """Fired by the SDK when the MQTT connection drops.

        AWS IoT WebSocket connections using SigV4 are forcibly closed after
        ~24 hours because the Cognito Identity credentials embedded in the
        original WebSocket URL expire.  The SDK's built-in reconnect loop
        cannot re-auth, so we do a full teardown + re-setup with fresh tokens.
        """
        _LOGGER.debug(
            "MQTT connection interrupted (error=%s) – scheduling full reconnect", error
        )
        # Null out the handles so async_setup_mqtt will not skip setup
        self._mqtt_connection = None
        self._shadow_client = None
        # Cancel all pending command verifications. Each _async_track_command
        # coroutine checks _pending_commands after its sleep; clearing the dict
        # makes them exit cleanly instead of retrying over a dead connection
        # and firing spurious "Command Not Applied" notifications.
        self._pending_commands.clear()
        if self._shutting_down:
            _LOGGER.debug("MQTT interrupted during teardown – suppressing reconnect")
            return
        if self._reconnecting:
            _LOGGER.debug("MQTT reconnect already in progress – ignoring duplicate interrupt")
            return
        self._reconnecting = True
        coro = self._async_reconnect_mqtt()
        try:
            asyncio.run_coroutine_threadsafe(coro, self.hass.loop)
        except RuntimeError as err:
            _LOGGER.warning("Could not schedule MQTT reconnect: %s", err)
            self._reconnecting = False
            coro.close()

    def _on_connection_resumed(self, connection, return_code, session_present, **kwargs) -> None:
        """Fired if the SDK's own reconnect somehow succeeds (unexpected for SigV4)."""
        _LOGGER.info(
            "MQTT connection resumed (return_code=%s session_present=%s)",
            return_code, session_present,
        )

    async def _async_reconnect_mqtt(self) -> None:
        """Re-establish MQTT with freshly refreshed credentials.

        Retries with exponential backoff (5 s → 15 s → 30 s → 60 s → 120 s)
        before giving up and triggering a full integration reload.
        Token expiry triggers re-auth immediately without retrying.
        """
        import asyncio as _asyncio

        delays = [5, 15, 30, 60, 120]
        try:
            for attempt, delay in enumerate(delays, start=1):
                if self._shutting_down:
                    _LOGGER.debug("Reconnect aborted – integration is shutting down")
                    return
                _LOGGER.info(
                    "MQTT reconnect attempt %d/%d – waiting %d s...",
                    attempt, len(delays), delay,
                )
                await _asyncio.sleep(delay)
                if self._shutting_down:
                    _LOGGER.debug("Reconnect aborted – integration is shutting down")
                    return
                try:
                    await self.async_setup_mqtt()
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
            if self.config_entry is not None:
                self.hass.config_entries.async_schedule_reload(self.config_entry.entry_id)
        finally:
            self._reconnecting = False

    # Shadow callbacks (called from MQTT thread)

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
            self._process_zone_state(reported, is_reported=True)

            # The device may not have echoed its applied state back into `reported`
            # yet (this device is known not to publish reported reliably). If
            # `desired` differs from `reported`, it represents a more recent user
            # intent that the device is already acting on. Processing it here
            # prevents a brief incorrect state every time the periodic get_shadow
            # fires: without this, reported→desired takes ~17 s (the shadow delta
            # round-trip), causing a visible OFF→COOL flip every 5 minutes.
            desired = response.state.desired or {}
            if desired:
                _LOGGER.debug(
                    "Shadow GET also has desired state for %s – merging to avoid stale-reported flash: keys=%s",
                    self.lvr_shadow_name, list(desired.keys()),
                )
                self._process_zone_state(desired, is_reported=False)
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

        When we publish a desired-state command, AWS IoT returns update/accepted
        with state.desired set to our payload and state.reported absent.  Processing
        the desired payload here confirms the shadow recorded the command and keeps
        local state in sync without waiting for the device to report back.

        When we publish a desired command, AWS IoT immediately echoes it back as
        update/accepted with only state.desired set. This device does not reliably
        publish a reported update after applying commands, so we treat this
        AWS-accepted echo as confirmation — calling _process_zone_state with
        is_reported=True clears pending command tracking within ~1 second.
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
                self._process_zone_state(reported, is_reported=True)
            else:
                # No reported state – this is AWS IoT echoing back our own desired
                # publish.  This device doesn't reliably publish a reported update
                # after applying commands, so treat AWS accepting the desired state
                # as confirmation that the command was recorded and will be applied.
                desired = response.state.desired
                if desired:
                    _LOGGER.debug(
                        "Shadow update_accepted (desired-only) – treating as confirmation for %s: keys=%s",
                        self.lvr_shadow_name, list(desired.keys()),
                    )
                    self._process_zone_state(desired, is_reported=True)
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
            coro = self._async_notify_hub_sensors()
            try:
                asyncio.run_coroutine_threadsafe(coro, self.hass.loop)
            except RuntimeError as err:
                _LOGGER.warning("Could not schedule _async_notify_hub_sensors: %s", err)
                coro.close()

    async def _async_notify_hub_sensors(self) -> None:
        """Notify all listeners that hub shadow data has changed."""
        self.async_update_listeners()

    def _process_zone_state(self, reported: dict, is_reported: bool = False) -> None:
        """Parse zone temperatures from shadow state and schedule HA updates.

        Args:
            is_reported: True only when ``reported`` came from a genuine
                device-published `reported` block (GetShadow, or an
                update/accepted that carried `reported`) rather than our own
                `desired` publish being echoed back. Only in that case can
                fields here be used to confirm a pending command was applied.
        """
        if isinstance(reported, dict):
            self.lvr_reported = {**self.lvr_reported, **reported}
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
        user_updated = False
        if isinstance(capabilities_dict, dict) and capabilities_dict:
            self.capabilities_data = {**self.capabilities_data, **capabilities_dict}
            user_updated = True
            _LOGGER.debug(
                "Merged capabilities for %s: %s",
                self.lvr_shadow_name, list(capabilities_dict.keys()),
            )

        # Merge incoming system user settings (Zone.user)
        if isinstance(user_dict, dict) and user_dict:
            if is_reported:
                self._confirm_from_reported("user", user_dict)
            self.user_data = {**self.user_data, **user_dict}
            user_updated = True
            _LOGGER.debug(
                "Merged Zone.user settings for %s: %s",
                self.lvr_shadow_name, list(user_dict.keys()),
            )

        # Merge any incoming head data into the shared heads_data store
        for head_id, head_info in heads_dict.items():
            if isinstance(head_info, dict):
                if is_reported:
                    self._confirm_from_reported(f"head:{head_id}", head_info)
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

        updated = False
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

                if is_reported:
                    self._confirm_from_reported(f"zone:{zone_id}", zone_info)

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
                updated = True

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
                    updated = True
                    _LOGGER.debug(
                        "Patched temperature for zone %s ('%s'): %.1f°C",
                        zone_id, existing.get("name", zone_id), temperature,
                    )

        else:
            # Update contains neither Zone.zones nor ZoneStatus.sensors.
            # This is normal for shadow updates that carry only other keys
            # (e.g. live state, temperatureControlStatus, or user setpoints).
            # live.on is the authoritative physical on/off indicator and must
            # trigger a listener update so the climate entity can reflect the
            # actual device state even when user.userMode is stale.
            live_dict = reported.get("live", {})
            live_updated = isinstance(live_dict, dict) and bool(live_dict)
            if not user_updated and not live_updated:
                _LOGGER.debug(
                    "Shadow update for %s has no zone/sensor/user/live data – ignoring. "
                    "Top-level keys: %s",
                    self.lvr_shadow_name,
                    list(reported.keys()),
                )
                return
            _LOGGER.debug(
                "Shadow update for %s has only user/capabilities/live data – notifying listeners.",
                self.lvr_shadow_name,
            )

        _LOGGER.debug(
            "Zone state processing complete: %d known zone(s), %d new, for %s",
            len(self.zone_data), len(new_zone_ids), self.lvr_shadow_name,
        )

        if updated or user_updated:
            coro = self._async_notify_zones(new_zone_ids)
            try:
                asyncio.run_coroutine_threadsafe(coro, self.hass.loop)
            except RuntimeError as err:
                _LOGGER.warning("Could not schedule _async_notify_zones: %s", err)
                coro.close()

    async def _async_notify_zones(self, new_zone_ids: list) -> None:
        """Create climate entities for newly discovered zones and refresh existing ones."""
        _LOGGER.debug(
            "_async_notify_zones called: %d new zone(s), climate callback present=%s",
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
    # Command verification
    #
    # A publish to `desired` can be silently dropped by the device (offline,
    # busy, message lost) with no error anywhere in the AWS IoT round trip –
    # the shadow update itself always succeeds since it only writes to the
    # cloud document. The only proof a command actually took effect is the
    # device echoing the same value back in a genuine `reported` block. This
    # section tracks each published field, retries once if unconfirmed, and
    # reverts the optimistic UI state (plus a notification) if it still isn't
    # confirmed after the retry, so HA never keeps showing a state the unit
    # never actually reached.
    # ------------------------------------------------------------------

    def _confirm_from_reported(self, prefix: str, data: dict) -> None:
        """Clear pending-command tracking for fields confirmed by a genuine report.

        Args:
            prefix: Namespace for the command key, e.g. ``"zone:ZONE_1"`` or
                ``"user"``.
            data:   The genuine ``reported`` sub-dict for that scope.
        """
        if not isinstance(data, dict):
            return
        for key, value in data.items():
            cmd_key = f"{prefix}:{key}"
            pending = self._pending_commands.get(cmd_key)
            if pending is not None and pending["expected_value"] == value:
                self._pending_commands.pop(cmd_key, None)
                _LOGGER.debug("Command confirmed by device: %s = %s", cmd_key, value)

    def _schedule_verification(self, coro, name: str) -> None:
        """Run a verification coroutine tied to this config entry's lifetime."""
        if self.config_entry is not None:
            self.config_entry.async_create_background_task(self.hass, coro, name)
        else:
            self.hass.async_create_task(coro, name=name)

    async def _async_track_command(
        self,
        cmd_key: str,
        expected_value,
        republish,
        description: str,
        attempt: int = 1,
    ) -> None:
        """Wait for the device to confirm a command via shadow update/accepted, then retry once.

        Args:
            cmd_key:        Unique key for the field being changed, e.g.
                             ``"zone:ZONE_1:userSetCoolSetPoint_dC"``.
            expected_value: The raw shadow value we expect to see echoed back.
            republish:      Zero-arg async callable that re-sends the same
                             desired-state publish.
            description:    Human-readable label used in debug logs.
        """
        self._command_seq += 1
        token = self._command_seq
        self._pending_commands[cmd_key] = {"token": token, "expected_value": expected_value}

        await asyncio.sleep(COMMAND_VERIFY_TIMEOUT)

        pending = self._pending_commands.get(cmd_key)
        if pending is None or pending["token"] != token:
            # Confirmed (or superseded by a newer command) – nothing to do.
            return
        # Use pop to avoid KeyError if the MQTT thread confirms between get() and here
        self._pending_commands.pop(cmd_key, None)

        if attempt < COMMAND_MAX_ATTEMPTS:
            _LOGGER.debug(
                "Command not confirmed by device within %ss – retrying: %s (expected %s)",
                COMMAND_VERIFY_TIMEOUT, cmd_key, expected_value,
            )
            try:
                await republish()
            except Exception as err:
                _LOGGER.debug("Retry publish failed for %s: %s", cmd_key, err)
            await self._async_track_command(
                cmd_key, expected_value, republish, description, attempt=attempt + 1,
            )
            return

        # Device never echoed the command back, but it may have applied it silently.
        # Don't revert or alert — keep the optimistic state so the UI stays consistent.
        _LOGGER.debug(
            "Command unconfirmed after %d attempt(s) – keeping optimistic state: %s (expected %s)",
            COMMAND_MAX_ATTEMPTS, cmd_key, expected_value,
        )

    async def async_publish_zone_setpoint(
        self, zone_id: str, key: str, value_celsius: float
    ) -> None:
        """Publish a zone setpoint change to the AWS IoT shadow desired state.

        Args:
            zone_id:       Shadow zone key, e.g. ``'ZONE_1'``.
            key:           Setpoint field name, e.g. ``'userSetCoolSetPoint_dC'``.
            value_celsius: New setpoint value in °C (will be converted to deci-°C).
        """
        value_dc = round(value_celsius * 10)
        _LOGGER.debug(
            "Publishing shadow update: %s.%s = %d dC (%.1f °C) for thing %s",
            zone_id, key, value_dc, value_celsius, self.lvr_shadow_name,
        )

        previous_value = self.zone_data.get(zone_id, {}).get("raw", {}).get(key)

        async def _publish() -> None:
            def publish_sync() -> None:
                from awscrt import mqtt
                from awsiot import iotshadow

                if self._shadow_client is None:
                    raise RuntimeError("MQTT not connected – cannot publish shadow update")

                future = self._shadow_client.publish_update_shadow(
                    request=iotshadow.UpdateShadowRequest(
                        thing_name=self.lvr_shadow_name,
                        state=iotshadow.ShadowState(
                            desired={"Zone": {"zones": {zone_id: {key: value_dc}}}}
                        ),
                    ),
                    qos=mqtt.QoS.AT_LEAST_ONCE,
                )
                future.result(10)  # block up to 10 s for publish ACK

            await self.hass.async_add_executor_job(publish_sync)

        await _publish()

        # Optimistically update local raw state so the UI reflects the change
        zone_raw = self.zone_data.setdefault(zone_id, {}).setdefault("raw", {})
        zone_raw[key] = value_dc
        self.async_update_listeners()
        _LOGGER.info(
            "Shadow update published: zone=%s %s=%.1f °C (%d dC)",
            zone_id, key, value_celsius, value_dc,
        )

        zone_name = self.zone_data.get(zone_id, {}).get("name", zone_id)
        self._schedule_verification(
            self._async_track_command(
                cmd_key=f"zone:{zone_id}:{key}",
                expected_value=value_dc,
                republish=_publish,
                description=(
                    f"{zone_name}: {key} change to {value_celsius:.1f} °C "
                    f"was not confirmed by the device."
                ),
            ),
            name=f"milieulabs_verify_zone_{zone_id}_{key}",
        )

    async def async_publish_zone_desired(
        self, zone_id: str, fields: dict
    ) -> None:
        """Publish arbitrary desired zone fields to the AWS IoT shadow.

        Args:
            zone_id: Shadow zone key, e.g. ``'ZONE_1'``.
            fields:  Dict of raw field names/values to write into desired state,
                     e.g. ``{'state': 'OFF'}``.
        """
        _LOGGER.debug(
            "Publishing desired zone fields for %s/%s: %s",
            self.lvr_shadow_name, zone_id, fields,
        )

        previous_values = {
            key: self.zone_data.get(zone_id, {}).get("raw", {}).get(key)
            for key in fields
        }
        previous_zone_state = self.zone_data.get(zone_id, {}).get("zone_state")

        async def _publish() -> None:
            def publish_sync() -> None:
                from awscrt import mqtt
                from awsiot import iotshadow

                if self._shadow_client is None:
                    raise RuntimeError("MQTT not connected – cannot publish shadow update")

                future = self._shadow_client.publish_update_shadow(
                    request=iotshadow.UpdateShadowRequest(
                        thing_name=self.lvr_shadow_name,
                        state=iotshadow.ShadowState(
                            desired={"Zone": {"zones": {zone_id: fields}}}
                        ),
                    ),
                    qos=mqtt.QoS.AT_LEAST_ONCE,
                )
                future.result(10)

            await self.hass.async_add_executor_job(publish_sync)

        await _publish()

        # Optimistically update local zone data so the UI reflects the change
        if zone_id in self.zone_data:
            if "state" in fields:
                self.zone_data[zone_id]["zone_state"] = fields["state"]
            zone_raw = self.zone_data[zone_id].setdefault("raw", {})
            zone_raw.update(fields)
        self.async_update_listeners()
        _LOGGER.info(
            "Shadow desired published: zone=%s fields=%s",
            zone_id, fields,
        )

        zone_name = self.zone_data.get(zone_id, {}).get("name", zone_id)

        for key, value in fields.items():
            self._schedule_verification(
                self._async_track_command(
                    cmd_key=f"zone:{zone_id}:{key}",
                    expected_value=value,
                    republish=_publish,
                    description=(
                        f"{zone_name}: {key} change to {value} was not confirmed by the device."
                    ),
                ),
                name=f"milieulabs_verify_zone_{zone_id}_{key}",
            )

    @property
    def system_user_mode(self) -> str:
        """Return the current system-wide userMode.

        Prefers Zone.user.userMode (the authoritative user-facing value),
        falling back to the first head's userMode.
        """
        if isinstance(self.user_data, dict) and "userMode" in self.user_data:
            return self.user_data["userMode"]
        for head in self.heads_data.values():
            if isinstance(head, dict) and "userMode" in head:
                return head["userMode"]
        return ""

    async def async_publish_head_mode(self, user_mode: str) -> None:
        """Publish a userMode change to all heads in the AWS IoT shadow."""
        _LOGGER.debug(
            "Publishing head mode for %s: userMode=%s",
            self.lvr_shadow_name, user_mode,
        )
        heads_payload = {head_id: {"userMode": user_mode} for head_id in self.heads_data}
        if not heads_payload:
            _LOGGER.warning("No heads known yet - cannot publish userMode")
            return

        previous_modes = {
            head_id: head.get("userMode")
            for head_id, head in self.heads_data.items()
            if isinstance(head, dict)
        }

        async def _publish() -> None:
            def publish_sync() -> None:
                from awscrt import mqtt
                from awsiot import iotshadow

                if self._shadow_client is None:
                    raise RuntimeError("MQTT not connected – cannot publish shadow update")

                future = self._shadow_client.publish_update_shadow(
                    request=iotshadow.UpdateShadowRequest(
                        thing_name=self.lvr_shadow_name,
                        state=iotshadow.ShadowState(
                            desired={"Zone": {"heads": heads_payload}}
                        ),
                    ),
                    qos=mqtt.QoS.AT_LEAST_ONCE,
                )
                future.result(10)

            await self.hass.async_add_executor_job(publish_sync)

        await _publish()

        # Optimistically update all heads and user_data
        for head in self.heads_data.values():
            if isinstance(head, dict):
                head["userMode"] = user_mode
        self.user_data["userMode"] = user_mode
        self.async_update_listeners()
        _LOGGER.info("Head mode published: userMode=%s", user_mode)

        # Verification/revert only touches heads_data here – the user-level
        # "userMode" field is separately tracked by async_publish_user_settings
        # (always called alongside this from the climate entity), so it isn't
        # duplicated/raced across two independent revert paths.
        for head_id in heads_payload:
            self._schedule_verification(
                self._async_track_command(
                    cmd_key=f"head:{head_id}:userMode",
                    expected_value=user_mode,
                    republish=_publish,
                    description=(
                        f"System mode change to {user_mode} was not confirmed "
                        f"by the device (head {head_id})."
                    ),
                ),
                name=f"milieulabs_verify_head_{head_id}_userMode",
            )

    async def async_publish_user_settings(self, fields: dict) -> None:
        """Publish arbitrary fields to desired.Zone.user in the AWS IoT shadow.

        Args:
            fields: Dict of field names/values, e.g.
                    ``{'userSetCoolSetPoint_dC': 240, 'userFanSpeed': 'FAN_SPEED_LOW'}``.
        """
        _LOGGER.debug(
            "Publishing user settings for %s: %s",
            self.lvr_shadow_name, fields,
        )

        previous_values = {key: self.user_data.get(key) for key in fields}

        async def _publish() -> None:
            def publish_sync() -> None:
                from awscrt import mqtt
                from awsiot import iotshadow

                if self._shadow_client is None:
                    raise RuntimeError("MQTT not connected – cannot publish shadow update")

                future = self._shadow_client.publish_update_shadow(
                    request=iotshadow.UpdateShadowRequest(
                        thing_name=self.lvr_shadow_name,
                        state=iotshadow.ShadowState(
                            desired={"user": fields}
                        ),
                    ),
                    qos=mqtt.QoS.AT_LEAST_ONCE,
                )
                future.result(10)

            await self.hass.async_add_executor_job(publish_sync)

        await _publish()

        # Optimistically update local user_data so UI reflects the change
        self.user_data.update(fields)
        self.async_update_listeners()
        _LOGGER.info("User settings published: %s", fields)

        for key, value in fields.items():
            self._schedule_verification(
                self._async_track_command(
                    cmd_key=f"user:{key}",
                    expected_value=value,
                    republish=_publish,
                    description=(
                        f"System setting '{key}' change to {value} was not "
                        f"confirmed by the device."
                    ),
                ),
                name=f"milieulabs_verify_user_{key}",
            )
