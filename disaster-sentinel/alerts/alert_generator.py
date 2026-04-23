"""
Multilingual Alert Generator
------------------------------
Generates calibrated public safety alerts in English, Spanish, and Mandarin
Chinese across three delivery channel formats: SMS (160 chars), social media
(280 chars), and agency briefing (full paragraph).

Uses an LLM API (Claude or OpenAI) with carefully engineered prompt templates
designed and tested against real evacuation alert examples from CAL FIRE's
public incident archives.

Key design principles:
- Language calibration is not just translation: each channel gets different
  phrasing optimized for reading level and delivery medium
- All factual content (gage heights, location names, shelter info) is passed
  as structured input — the LLM handles phrasing, not facts
- Output is validated against a safety checklist before use
- Generation time target: under 90 seconds for all three languages and formats

Author: Rajat Agrawal
Project: disaster-sentinel
"""

import json
import logging
import os
import time
from dataclasses import dataclass
from typing import Dict, Any, Optional
import anthropic

# ─── Configuration ────────────────────────────────────────────────────────────

CLAUDE_MODEL = "claude-sonnet-4-6"
MAX_TOKENS = 1500
GENERATION_TIMEOUT = 60  # seconds per language

# ─── Data Classes ─────────────────────────────────────────────────────────────

@dataclass
class AlertInput:
    """Structured input for alert generation. Facts only — no phrasing."""
    event_id: str
    event_type: str           # e.g. "FLOOD_WARNING", "FIRE_WARNING"
    risk_level: str           # "CRITICAL", "HIGH", "MODERATE"
    county_name: str
    state: str
    headline: str
    gage_height_ft: Optional[float] = None
    flood_stage_ft: Optional[float] = None
    exceedance_pct: Optional[float] = None
    wind_speed_mph: Optional[float] = None
    fire_acres: Optional[float] = None
    shelter_locations: Optional[str] = None
    emergency_phone: Optional[str] = None
    agency_website: Optional[str] = None
    expires_utc: Optional[str] = None

    def to_facts_string(self) -> str:
        """Render structured facts as a clean string for the prompt."""
        lines = [
            f"Event type: {self.event_type}",
            f"Risk level: {self.risk_level}",
            f"Location: {self.county_name}, {self.state}",
            f"Headline: {self.headline}",
        ]
        if self.gage_height_ft is not None:
            lines.append(f"Current water level: {self.gage_height_ft:.1f} feet")
        if self.flood_stage_ft is not None:
            lines.append(f"Official flood stage: {self.flood_stage_ft:.1f} feet")
        if self.exceedance_pct is not None and self.exceedance_pct > 0:
            lines.append(f"Current level is {self.exceedance_pct:.1f}% above flood stage")
        if self.wind_speed_mph is not None:
            lines.append(f"Maximum wind speed: {self.wind_speed_mph:.0f} mph")
        if self.fire_acres is not None:
            lines.append(f"Fire size: {self.fire_acres:.0f} acres")
        if self.shelter_locations:
            lines.append(f"Emergency shelters: {self.shelter_locations}")
        if self.emergency_phone:
            lines.append(f"Emergency phone: {self.emergency_phone}")
        if self.agency_website:
            lines.append(f"Updates: {self.agency_website}")
        return "\n".join(lines)


@dataclass
class GeneratedAlert:
    """Output from the alert generator for one event."""
    event_id: str
    risk_level: str
    generation_time_seconds: float
    english: Dict[str, str]   # {"sms": ..., "social": ..., "briefing": ...}
    spanish: Dict[str, str]
    mandarin: Dict[str, str]
    validation_passed: bool
    validation_notes: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "risk_level": self.risk_level,
            "generation_time_seconds": round(self.generation_time_seconds, 2),
            "alerts": {
                "en": self.english,
                "es": self.spanish,
                "zh": self.mandarin,
            },
            "validation_passed": self.validation_passed,
            "validation_notes": self.validation_notes,
        }


# ─── Prompt Templates ────────────────────────────────────────────────────────

SYSTEM_PROMPT = """You are a public safety alert writer for U.S. emergency management agencies. 
Your job is to generate clear, accurate, and actionable emergency alerts from structured 
disaster event data. 

Rules you must follow:
1. Use ONLY the facts provided. Do not add information that is not in the input.
2. SMS alerts must be 160 characters or fewer.
3. Social media alerts must be 280 characters or fewer.
4. Agency briefing alerts should be 2-4 sentences in formal language.
5. For Spanish and Mandarin: translate naturally, not word-for-word. Use natural phrasing for the language.
6. Always include the location (county and state) in every alert.
7. For CRITICAL or HIGH risk events, include a clear action directive (evacuate, seek shelter, etc).
8. Never use ALL CAPS for entire alerts — only for labels like "FLOOD WARNING".
9. Return ONLY the JSON object requested. No preamble, no explanation."""

def _build_alert_prompt(alert_input: AlertInput, language: str) -> str:
    """Build the alert generation prompt for a specific language."""
    lang_instruction = {
        "english": "Generate alerts in clear, plain American English suitable for a general public audience.",
        "spanish": "Generate alerts in natural Mexican/US Spanish (español). Use clear, everyday language — not formal bureaucratic Spanish.",
        "mandarin": "Generate alerts in Simplified Chinese (简体中文) as spoken in the United States Chinese-American community. Use clear, everyday language."
    }.get(language, "Generate alerts in English.")

    return f"""
{lang_instruction}

Disaster event facts:
{alert_input.to_facts_string()}

Generate three alert formats for this event. Return a JSON object with exactly this structure:
{{
  "sms": "SMS alert text (max 160 characters, must include location and key action)",
  "social": "Social media post (max 280 characters, can include emoji if appropriate for urgency)",
  "briefing": "Agency briefing text (2-4 formal sentences for emergency management professionals)"
}}

Return only the JSON object. No other text.
"""


# ─── Validation ──────────────────────────────────────────────────────────────

def _validate_alert_output(alert_dict: Dict[str, str], alert_input: AlertInput) -> tuple[bool, str]:
    """
    Validate generated alert output against safety checklist.
    Returns (passed, notes).
    """
    notes = []

    sms = alert_dict.get("sms", "")
    social = alert_dict.get("social", "")
    briefing = alert_dict.get("briefing", "")

    # Check length limits
    if len(sms) > 160:
        notes.append(f"SMS exceeds 160 chars ({len(sms)})")
    if len(social) > 280:
        notes.append(f"Social exceeds 280 chars ({len(social)})")

    # Check location is mentioned
    location_check = alert_input.county_name.split()[0].lower()
    if location_check not in sms.lower() and location_check not in social.lower():
        notes.append("Location not clearly mentioned in SMS or social alert")

    # Check all formats are non-empty
    if not sms.strip():
        notes.append("SMS alert is empty")
    if not social.strip():
        notes.append("Social alert is empty")
    if not briefing.strip():
        notes.append("Briefing alert is empty")

    # Check action directive for high-risk events
    if alert_input.risk_level in ("CRITICAL", "HIGH"):
        action_words = ["evacuate", "evacue", "shelter", "move", "leave", "go to",
                        "撤离", "避难", "离开", "前往"]
        has_action = any(word in sms.lower() or word in social.lower()
                        for word in action_words)
        if not has_action:
            notes.append("High-risk alert missing clear action directive")

    passed = len(notes) == 0
    return passed, "; ".join(notes) if notes else "All validation checks passed"


# ─── Core Generator ───────────────────────────────────────────────────────────

class AlertGenerator:
    """
    Multilingual alert generator using Claude API.
    Generates English, Spanish, and Mandarin alerts across SMS, social, and briefing formats.
    """

    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or os.environ.get("ANTHROPIC_API_KEY")
        if not self.api_key:
            raise ValueError(
                "ANTHROPIC_API_KEY environment variable is required. "
                "Set it in your .env file."
            )
        self.client = anthropic.Anthropic(api_key=self.api_key)
        logging.info("AlertGenerator initialized with Claude API")

    def _call_llm(self, prompt: str) -> Optional[Dict[str, str]]:
        """Call Claude API and parse JSON response."""
        try:
            message = self.client.messages.create(
                model=CLAUDE_MODEL,
                max_tokens=MAX_TOKENS,
                system=SYSTEM_PROMPT,
                messages=[{"role": "user", "content": prompt}]
            )
            content = message.content[0].text.strip()

            # Strip markdown code blocks if present
            if content.startswith("```"):
                content = content.split("```")[1]
                if content.startswith("json"):
                    content = content[4:]
            content = content.strip()

            return json.loads(content)

        except json.JSONDecodeError as e:
            logging.error(f"Failed to parse LLM JSON response: {e}")
            return None
        except Exception as e:
            logging.error(f"LLM API call failed: {e}")
            return None

    def generate(self, alert_input: AlertInput) -> Optional[GeneratedAlert]:
        """
        Generate multilingual alerts for a disaster event.
        Returns GeneratedAlert with English, Spanish, and Mandarin outputs.
        Target: under 90 seconds total.
        """
        start_time = time.time()
        logging.info(f"Generating alerts for event {alert_input.event_id} | Risk: {alert_input.risk_level}")

        results = {}
        all_valid = True
        validation_notes = []

        for language in ["english", "spanish", "mandarin"]:
            prompt = _build_alert_prompt(alert_input, language)
            lang_result = self._call_llm(prompt)

            if lang_result is None:
                logging.warning(f"Failed to generate {language} alerts for {alert_input.event_id}")
                lang_result = {
                    "sms": f"[{language.upper()} GENERATION FAILED] {alert_input.headline}",
                    "social": f"[{language.upper()} GENERATION FAILED] {alert_input.headline}",
                    "briefing": f"[{language.upper()} GENERATION FAILED] {alert_input.headline}"
                }
                all_valid = False
                validation_notes.append(f"{language} generation failed")
            else:
                passed, notes = _validate_alert_output(lang_result, alert_input)
                if not passed:
                    all_valid = False
                    validation_notes.append(f"{language}: {notes}")

            results[language] = lang_result
            logging.info(f"  {language.capitalize()} alerts generated in {time.time() - start_time:.1f}s")

        total_time = time.time() - start_time
        logging.info(f"All alerts generated in {total_time:.1f}s for event {alert_input.event_id}")

        return GeneratedAlert(
            event_id=alert_input.event_id,
            risk_level=alert_input.risk_level,
            generation_time_seconds=total_time,
            english=results.get("english", {}),
            spanish=results.get("spanish", {}),
            mandarin=results.get("mandarin", {}),
            validation_passed=all_valid,
            validation_notes="; ".join(validation_notes) if validation_notes else "All checks passed",
        )


# ─── Factory Function ────────────────────────────────────────────────────────

def generate_alert_from_event(event: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Convenience function: takes a disaster_events row, generates alerts,
    returns the GeneratedAlert as a dictionary.
    """
    parameters = {}
    if event.get("parameters"):
        try:
            parameters = json.loads(event["parameters"]) if isinstance(event["parameters"], str) else event["parameters"]
        except (json.JSONDecodeError, TypeError):
            pass

    alert_input = AlertInput(
        event_id=event.get("event_id", ""),
        event_type=event.get("event_type", ""),
        risk_level=event.get("risk_level", "HIGH"),
        county_name=event.get("county_name", "Unknown County"),
        state=event.get("state", ""),
        headline=event.get("headline", "Emergency alert"),
        gage_height_ft=parameters.get("gage_height_ft"),
        flood_stage_ft=parameters.get("flood_stage_ft"),
        exceedance_pct=parameters.get("exceedance_pct"),
        wind_speed_mph=parameters.get("wind_speed_mph"),
        fire_acres=parameters.get("fire_acres"),
        shelter_locations=None,     # Would be populated from a shelter database
        emergency_phone="911",
        agency_website="weather.gov",
    )

    try:
        generator = AlertGenerator()
        result = generator.generate(alert_input)
        return result.to_dict() if result else None
    except Exception as e:
        logging.error(f"Alert generation failed for {event.get('event_id')}: {e}")
        return None


# ─── Quick Demo ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    """
    Demo: Generate alerts for a Harvey-like flood scenario.
    Requires ANTHROPIC_API_KEY environment variable.
    """
    import sys

    if not os.environ.get("ANTHROPIC_API_KEY"):
        print("Set ANTHROPIC_API_KEY environment variable to run this demo.")
        sys.exit(1)

    demo_input = AlertInput(
        event_id="DEMO-HARVEY-48201",
        event_type="FLOOD_WARNING",
        risk_level="HIGH",
        county_name="Harris County",
        state="TX",
        headline="Flood Warning issued for Harris County — Buffalo Bayou at 32.4 ft (flood stage: 22.0 ft)",
        gage_height_ft=32.4,
        flood_stage_ft=22.0,
        exceedance_pct=47.3,
        shelter_locations="NRG Center, George R. Brown Convention Center",
        emergency_phone="713-WEATHER",
        agency_website="weather.gov/houston",
    )

    print(f"\n=== disaster-sentinel Alert Generator Demo ===")
    print(f"Event: {demo_input.event_id}")
    print(f"Risk:  {demo_input.risk_level}")
    print(f"\nGenerating multilingual alerts...\n")

    generator = AlertGenerator()
    result = generator.generate(demo_input)

    if result:
        output = result.to_dict()
        print(f"Generation time: {output['generation_time_seconds']:.1f}s")
        print(f"Validation: {output['validation_notes']}\n")

        for lang_code, lang_name in [("en", "English"), ("es", "Spanish"), ("zh", "Mandarin")]:
            print(f"--- {lang_name} ---")
            alerts = output["alerts"][lang_code]
            print(f"SMS ({len(alerts.get('sms',''))} chars):\n  {alerts.get('sms','')}")
            print(f"Social ({len(alerts.get('social',''))} chars):\n  {alerts.get('social','')}")
            print(f"Briefing:\n  {alerts.get('briefing','')}\n")
    else:
        print("Alert generation failed. Check your API key and network connection.")
