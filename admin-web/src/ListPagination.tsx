import { Button, Typography } from '@mui/material';

export const pageSizes = [25, 50, 100] as const;

export function ListPagination({ page, size, total, onPage, onSize }: {
  page: number; size: number; total: number; onPage: (page: number) => void; onSize: (size: (typeof pageSizes)[number]) => void;
}) {
  const lastPage = Math.max(1, Math.ceil(total / size));
  return (
    <nav className="content-pages" aria-label="Content pagination">
      <label>Rows per page <select value={size} onChange={event => {
        const next = pageSizes.find(option => option === Number(event.target.value));
        if (next !== undefined) onSize(next);
      }}>
        {pageSizes.map(option => <option key={option}>{option}</option>)}
      </select></label>
      <Button disabled={page <= 1} onClick={() => onPage(Math.min(page - 1, lastPage))}>Previous page</Button>
      <Typography component="span">Page {page} of {lastPage} · {total.toLocaleString()} records</Typography>
      <Button disabled={page >= lastPage} onClick={() => onPage(page + 1)}>Next page</Button>
    </nav>
  );
}
