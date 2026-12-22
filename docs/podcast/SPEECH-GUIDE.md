# CyberNews speech guide

Use the notes below while writing the first draft for either show. Keep the correct spelling in the saved script and the exact source details in the show notes. Use Anvil's [shared pronunciation guide](../../deploy/podcast/pronunciation-guide.json) for recurring names and the episode's pronunciation field for new ones. Use `written term=spoken sound`, such as `TAURON=TOW-ron`. Keep explanations and stress notes out of the spoken cue.

| Recurring difficulty | Drafting rule |
| --- | --- |
| Redis, Natália and other recurring names | Use the written name and let Anvil apply its shared cue. Refer back to the person or product by a clear role or description after the first mention. |
| Unfamiliar product names and acronyms, such as MiCollab, MiVoice, LiteLLM and CISA | Introduce one name per short sentence. Use a familiar description or unambiguous short name afterward. Expand an acronym once if that is easier to say. Give a new name its own pronunciation cue when needed. |
| Long build numbers, stacked patch branches and migration prerequisites | Identify the affected product and urgency on air. Link the exact per-version instructions. If a version is essential to a listener's decision, give it a short sentence of its own with each component spoken distinctly. |
| Multiple precise times, two time zones and sequences of dates | Lead with the relevant Eastern news day. If a precise time matters, give it one clock and an explicit zone. Keep additional time conversions in the show notes. Preserve material deadlines and their conditions. |
| Large counts mixed with dates or identifiers | Put the count and exactly what it counts in a short sentence. Use natural spoken number words and preserve the value the source supports. |
| Several conditional instructions in one breath | Keep the qualifying condition next to its action and use one action per sentence. For a brief, give the urgent safe next step and link the full procedure. |
| Terms repeatedly misrecognized in an unchanged sentence, such as forensic triage | Use an accurate plain-language description where the distinction is preserved. Keep the formal term in the notes. Retain an exact term when it changes the meaning or audience. |

When a recording fails verification, Anvil regenerates flagged sentences using fresh seeds and available phonetic cues when the take has usable sentence boundaries. It can also regenerate a complete flagged turn if the boundary is unclear or the audio is damaged. The workflow allows two ordinary audio repairs and a third when an unused pronunciation cue applies. Each mix goes through the transcript and sound checks again. Pronunciation and transcript failures that exhaust repairs stay on hold with the flagged turns, the first expected and recognized phrases, and a time range on the private recording in Admin. A render interruption or inference failure has its own two checkpoint retries.
