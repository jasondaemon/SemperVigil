// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, expect, it } from 'vitest';
import { App } from './App';

afterEach(cleanup);

it('opens platform documentation from Admin and resolves all diagram steps', async () => {
  const base = '/admin/workspace';
  render(<MemoryRouter basename={base} initialEntries={[`${base}/system`]}><App /></MemoryRouter>);
  const link = screen.getByRole('link', { name: 'Documentation' });
  expect(link.getAttribute('href')).toBe(`${base}/documentation`);
  fireEvent.click(link);
  expect(await screen.findByRole('heading', { name: 'Article and publication flow' })).toBeTruthy();
  const diagram = screen.getByRole('figure');
  const steps = within(diagram).getAllByRole('link');
  expect(steps).toHaveLength(5);
  for (const anchor of steps) {
    const selectors = document.querySelectorAll(anchor.getAttribute('href')!);
    expect(selectors).toHaveLength(1);
    expect(selectors[0].querySelector('h3')?.textContent).toBe(anchor.textContent);
  }
  expect(screen.getByRole('heading', { name: 'Verified operating evidence and pending changes' })).toBeTruthy();
});
