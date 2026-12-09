import { useState } from 'react';
import type { FormEvent } from 'react';
import type { EditableCudyCycle } from '../types';
import { WAN_UNIT_BYTES } from '../lib/cudy';
import type { WANUnit } from '../lib/cudy';

function dateInput(ts: number) {
  const date = new Date(ts * 1000);
  return new Date(date.getTime() - date.getTimezoneOffset() * 60_000).toISOString().slice(0, 19);
}

export function CudyCycleControls({ cycle, active, version, unit, onSaved }: {
  cycle?: EditableCudyCycle | null;
  active?: EditableCudyCycle | null;
  version: number;
  unit: WANUnit;
  onSaved: (id: string, isActive: boolean) => void;
}) {
  const [editor, setEditor] = useState<{ cycle: EditableCudyCycle | null; version: number; unit: WANUnit }>();
  return <>
    <div className="wan-cycle-actions">
      <button type="button" disabled={!!editor} onClick={() => setEditor({ cycle: null, version, unit })}>Start New Cycle</button>
      {cycle && <button type="button" disabled={!!editor} onClick={() => setEditor({ cycle, version, unit })}>Edit Cycle</button>}
    </div>
    {editor && <CudyCycleEditor {...editor} active={active} onCancel={() => setEditor(undefined)}
      onSaved={(id, isActive) => { setEditor(undefined); onSaved(id, isActive); }} />}
  </>;
}

function CudyCycleEditor({ cycle, active, version, unit, onCancel, onSaved }: {
  cycle: EditableCudyCycle | null;
  active?: EditableCudyCycle | null;
  version: number;
  unit: WANUnit;
  onCancel: () => void;
  onSaved: (id: string, isActive: boolean) => void;
}) {
  const prior = cycle ?? active;
  const night = prior?.night_window;
  const initialAllowance = prior ? String(prior.allowance_bytes / WAN_UNIT_BYTES[unit]) : '';
  const initialNightAllowance = night?.night_allowance_bytes ? String(night.night_allowance_bytes / WAN_UNIT_BYTES[unit]) : '';
  const [nightEnabled, setNightEnabled] = useState(night?.enabled ?? false);
  const [nightMode, setNightMode] = useState(night?.mode ?? 'zero_rated');
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const fields = new FormData(event.currentTarget);
    const value = (field: string) => String(fields.get(field) ?? '');
    const allowance = value('allowance');
    const bytes = allowance === initialAllowance && prior
      ? prior.allowance_bytes : Math.round(Number(allowance) * WAN_UNIT_BYTES[unit]);
    const nightAllowance = value('night_allowance');
    const nightBytes = nightAllowance === initialNightAllowance ? night?.night_allowance_bytes
      : nightAllowance ? Math.round(Number(nightAllowance) * WAN_UNIT_BYTES[unit]) : undefined;
    if (!Number.isSafeInteger(bytes) || bytes <= 0 || (nightBytes !== undefined && (!Number.isSafeInteger(nightBytes) || nightBytes <= 0))) {
      setError('Enter an allowance that converts to a positive byte count.');
      return;
    }
    const start = Math.floor(new Date(value('start')).getTime() / 1000);
    const end = fields.has('end') ? Math.floor(new Date(value('end')).getTime() / 1000) : undefined;
    if (!Number.isFinite(start) || (end !== undefined && !Number.isFinite(end))) {
      setError('Enter valid cycle dates.');
      return;
    }
    setSaving(true);
    setError('');
    try {
      const response = await fetch(cycle ? '/api/cudy/cycles/' + encodeURIComponent(cycle.id) : '/api/cudy/cycles', {
        method: cycle ? 'PUT' : 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          version, start_ts: start, end_ts: end, label: value('label'), notes: value('notes'),
          allowance_bytes: bytes,
          night_window: {
            enabled: nightEnabled, mode: nightMode,
            start_time: fields.has('night_start') ? value('night_start') : night?.start_time ?? '',
            end_time: fields.has('night_end') ? value('night_end') : night?.end_time ?? '',
            discount_pct: nightEnabled ? Number(value('discount')) : night?.discount_pct ?? 100,
            night_allowance_bytes: nightMode === 'separate_pool' ? nightBytes : undefined,
          },
        }),
      });
      if (!response.ok) {
        const message = response.status === 409
          ? 'The cycle overlaps another cycle or changed while you were editing. Refresh the cycle and try again.'
          : (await response.text()).trim();
        throw new Error(message || 'Could not save the billing cycle.');
      }
      const saved = await response.json();
      onSaved(saved.id, saved.end_ts == null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Could not save the billing cycle.');
    } finally {
      setSaving(false);
    }
  }

  const localZone = Intl.DateTimeFormat().resolvedOptions().timeZone;
  return <form className="wan-cycle-editor" onSubmit={save} aria-label={cycle ? 'Edit cycle' : 'Start new cycle'}>
    {!cycle && active && <p>Starting a new cycle closes {active.label || 'the active cycle'} at the new start time.</p>}
    <fieldset disabled={saving}>
      <label>Cycle label<input name="label" required defaultValue={cycle?.label} maxLength={120} /></label>
      <label>Starts at ({localZone})<input name="start" type="datetime-local" step="1" required
        defaultValue={dateInput(cycle?.start_ts ?? Date.now() / 1000)} /></label>
      {cycle?.end_ts != null && <label>Ends at ({localZone})<input name="end" type="datetime-local" step="1" required defaultValue={dateInput(cycle.end_ts)} /></label>}
      <label>Allowance ({unit})<input name="allowance" type="number" required min="0" step="any" defaultValue={initialAllowance} /></label>
      <label>Notes<textarea name="notes" defaultValue={cycle?.notes} maxLength={4000} /></label>
      <label className="wan-cycle-check"><input type="checkbox" checked={nightEnabled}
        onChange={event => setNightEnabled(event.target.checked)} /> Enable night window</label>
      {nightEnabled && <>
        <label>Night start ({cycle?.timezone || 'Africa/Tripoli'})<input name="night_start" type="time" required defaultValue={night?.start_time || '00:00'} /></label>
        <label>Night end<input name="night_end" type="time" required defaultValue={night?.end_time || '06:00'} /></label>
        <label>Night accounting<select value={nightMode} onChange={event => setNightMode(event.target.value as typeof nightMode)}>
          <option value="zero_rated">Discounted usage</option><option value="separate_pool">Separate allowance</option>
        </select></label>
        <label>Night discount (%)<input name="discount" type="number" required min="0" max="100" defaultValue={night?.discount_pct ?? 100} /></label>
        {nightMode === 'separate_pool' && <label>Night allowance ({unit})<input name="night_allowance" type="number"
          min="0" step="any" defaultValue={initialNightAllowance} /></label>}
      </>}
    </fieldset>
    {error && <p role="alert">{error}</p>}
    <div className="wan-cycle-actions">
      <button type="submit" disabled={saving}>{saving ? 'Saving…' : 'Save Cycle'}</button>
      <button type="button" disabled={saving} onClick={onCancel}>Cancel</button>
    </div>
  </form>;
}
