"""Exact statistical outputs with bounded duplicate arithmetic."""


def test_ols_reuses_symmetric_products_without_changing_arithmetic():
    from fred_pipeline.writer.regime_stats import _ols_rss, _solve

    products = []

    class Counted(float):
        def __mul__(self, other):
            if isinstance(other, Counted):
                products.append(1)
            return float(self) * float(other)

    for singular in (False, True):
        rows = [
            [
                1.0,
                float(i) / 7,
                float(i) / 7 if singular else (i % 3) / 11,
                (i % 5) / 13,
            ]
            for i in range(30)
        ]
        y = [(i % 7) / 17 for i in range(30)]
        k = len(rows[0])
        gram = [[sum(r[i] * r[j] for r in rows) for j in range(k)] for i in range(k)]
        rhs = [sum(r[i] * v for r, v in zip(rows, y)) for i in range(k)]
        theta = _solve(gram, rhs)
        if theta is None:
            ridge = 1e-8 * (sum(gram[i][i] for i in range(k)) / k or 1.0)
            theta = _solve(
                [
                    [gram[i][j] + (ridge if i == j else 0.0) for j in range(k)]
                    for i in range(k)
                ],
                rhs,
            )
        expected = sum(
            (v - sum(t * x for t, x in zip(theta, row))) ** 2 for row, v in zip(rows, y)
        )
        products.clear()
        actual = _ols_rss([[Counted(v) for v in row] for row in rows], y)
        assert actual.hex() == expected.hex()
        assert len(products) <= len(rows) * k * (k + 1) // 2
