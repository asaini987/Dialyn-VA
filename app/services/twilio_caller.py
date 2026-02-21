from twilio.rest import Client

class TwilioCaller:
    def __init__(self, account_sid, auth_token, phone_number, call_audio_stt_ws_url):
        self._client = Client(account_sid, auth_token)
        self._phone_number = phone_number
        self._call_audio_stt_ws_url = call_audio_stt_ws_url

    def start_outbound_call(self, to_number):
        """
        Initiates an outbound phone call using the Twilio API and starts a WebSocket audio stream.
        Stream is bidirectional.

        Args:
            to_number (str): The destination phone number in E.164 format (e.g., '+15551234567').

        Returns:
            str: The SID (unique identifier) of the initiated call.
        """
        call = self._client.calls.create(
            to=to_number,
            from_=self._phone_number,
            twiml=f"""
                <Response>
                <Connect>
                    <Stream url="{self._call_audio_stt_ws_url}" />
                </Connect>
                </Response>
            """
        )

        return call.sid
    