import { useState, useEffect } from 'react';
import type { ReactNode } from 'react';
import { ChevronLeft, ChevronRight, Search, RotateCcw, Inbox } from 'lucide-react';

type Filter<Row> = {
  key: string;
  label: string;
  options: { value: string; label: string }[];
  value: (row: Row) => string | string[];
};
export type Column<Row> = {
  key: string;
  title: string;
  render: (row: Row, index: number) => ReactNode;
  className?: string;
};

export default function ManagementTable<Row>({
  rows,
  columns,
  rowKey,
  searchText,
  placeholder,
  filters = [],
  initialFilters = {},
  title,
  emptyText,
  action,
}: {
  rows: Row[];
  columns: Column<Row>[];
  rowKey: (row: Row) => string;
  searchText: (row: Row) => string;
  placeholder: string;
  filters?: Filter<Row>[];
  initialFilters?: Record<string, string>;
  title: string;
  emptyText: string;
  action?: ReactNode;
}) {
  const key = 'table:' + title;
  const previous = JSON.parse(sessionStorage.getItem(key) || 'null');
  const [search, setSearch] = useState<string>(previous?.search || '');
  const [filterValues, setFilterValues] = useState<Record<string, string>>(
    previous?.filters || initialFilters,
  );
  const [query, setQuery] = useState({ search, filters: filterValues });
  const [page, setPage] = useState<number>(previous?.page || 1);
  const [pageSize, setPageSize] = useState<number>(previous?.pageSize || 10);
  useEffect(() => {
    sessionStorage.setItem(key, JSON.stringify({ ...query, page, pageSize }));
  }, [query, page, pageSize, key]);
  const filtered = rows.filter(
    (row) =>
      searchText(row).toLowerCase().includes(query.search.trim().toLowerCase()) &&
      filters.every(
        (filter) =>
          !query.filters[filter.key] || [filter.value(row)].flat().includes(query.filters[filter.key]),
      ),
  );
  const pages = Math.max(1, Math.ceil(filtered.length / pageSize));
  const currentPage = Math.min(page, pages);
  const pageRows = filtered.slice((currentPage - 1) * pageSize, currentPage * pageSize);
  const firstPage = Math.max(1, Math.min(currentPage - 2, pages - 4));
  return (
    <>
      <form
        className="query-panel"
        onSubmit={(event) => {
          event.preventDefault();
          setQuery({ search, filters: { ...filterValues } });
          setPage(1);
        }}
      >
        <label className="query-field query-search">
          <span>关键词</span>
          <div>
            <Search size={15} />
            <input
              aria-label="查询关键词"
              value={search}
              placeholder={placeholder}
              onChange={(event) => setSearch(event.target.value)}
            />
          </div>
        </label>
        {filters.map((filter) => (
          <label className="query-field" key={filter.key}>
            <span>{filter.label}</span>
            <select
              aria-label={filter.label}
              value={filterValues[filter.key] || ''}
              onChange={(event) =>
                setFilterValues((values) => ({ ...values, [filter.key]: event.target.value }))
              }
            >
              <option value="">全部{filter.label}</option>
              {filter.options.map((option) => (
                <option value={option.value} key={option.value}>
                  {option.label}
                </option>
              ))}
            </select>
          </label>
        ))}
        <div className="query-buttons">
          <button className="button button-primary" type="submit">
            <Search size={14} />
            查询
          </button>
          <button
            type="button"
            className="button button-light"
            onClick={() => {
              setSearch('');
              setFilterValues({});
              setQuery({ search: '', filters: {} });
              setPage(1);
            }}
          >
            <RotateCcw size={14} />
            重置
          </button>
        </div>
      </form>
      <section className="management-table-card">
        <div className="management-table-heading">
          <h2>
            {title}
            <span>{filtered.length}</span>
          </h2>
          <div>{action}</div>
        </div>
        <div className="management-table-scroll">
          <table className="management-table">
            <thead>
              <tr>
                {columns.map((column) => (
                  <th key={column.key} className={column.className}>
                    {column.title}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {pageRows.map((row, index) => (
                <tr key={rowKey(row)}>
                  {columns.map((column) => (
                    <td key={column.key} className={column.className}>
                      {column.render(row, (currentPage - 1) * pageSize + index)}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
          {pageRows.length === 0 && (
            <div className="management-empty">
              <span>
                <Inbox size={30} />
              </span>
              <h3>{rows.length ? '未找到匹配的记录' : emptyText}</h3>
              <p>{rows.length ? '调整查询条件或点击重置，查看全部记录。' : ''}</p>
            </div>
          )}
        </div>
        <div className="pagination">
          <span>
            共 <strong>{filtered.length}</strong> 条记录
            {filtered.length > 0 && (
              <span className="pagination-range">
                ，当前 {(currentPage - 1) * pageSize + 1}–
                {Math.min(currentPage * pageSize, filtered.length)} 条
              </span>
            )}
          </span>
          <div>
            <select
              aria-label="每页条数"
              value={pageSize}
              onChange={(event) => {
                setPageSize(Number(event.target.value));
                setPage(1);
              }}
            >
              <option value={5}>5 条 / 页</option>
              <option value={10}>10 条 / 页</option>
              <option value={20}>20 条 / 页</option>
            </select>
            <button
              aria-label="上一页"
              disabled={currentPage === 1}
              onClick={() => setPage(currentPage - 1)}
            >
              <ChevronLeft size={14} />
            </button>
            {Array.from({ length: Math.min(5, pages) }, (_, index) => firstPage + index).map((index) => (
              <button
                aria-label={`第 ${index} 页`}
                aria-current={currentPage === index ? 'page' : undefined}
                className={currentPage === index ? 'active' : ''}
                key={index}
                onClick={() => setPage(index)}
              >
                {index}
              </button>
            ))}
            <button
              aria-label="下一页"
              disabled={currentPage === pages}
              onClick={() => setPage(currentPage + 1)}
            >
              <ChevronRight size={14} />
            </button>
            <span className="page-total">共 {pages} 页</span>
          </div>
        </div>
      </section>
    </>
  );
}
