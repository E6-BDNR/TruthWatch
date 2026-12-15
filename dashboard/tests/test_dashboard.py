"""Pruebas del dashboard y del reporte con los datos sintéticos de sample.py (sin el clúster).

    cd dashboard && python -m unittest discover tests
    docker compose run --rm dashboard python -m unittest discover tests
"""
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
os.environ["TW_SAMPLE"] = "1"

import charts  # noqa: E402
import sample  # noqa: E402


class Charts(unittest.TestCase):
    def specs(self):
        pr, _ = sample.hashtag_centrality()
        al = sample.alerts()
        q = sample.quality()
        return {
            "picos": charts.spikes_bar(sample.insight("insight_spikes")),
            "serie": charts.topic_timeline(sample.topic_series("Ukraine"), "Ukraine"),
            "grupos": charts.clusters_scatter(sample.insight("insight_clusters")),
            "wikipedia": charts.edit_wars_bar(sample.insight("insight_edit_wars")),
            "patrones": charts.patterns_bar(sample.insight("insight_cross")),
            "entidad": charts.entity_overlay(sample.entity_hourly("Q1"), "Q1"),
            "tono": charts.tone_slope_bar(sample.insight("insight_news_trend")),
            "alertas": charts.alerts_bar(al),
            "ranking": charts.ranking_bar(pr, "hashtag", "score", "t", "s", "x"),
            "calidad": charts.quality_bars(q),
        }

    def test_specs_are_valid_vega_lite(self):
        for name, chart in self.specs().items():
            with self.subTest(name):
                spec = chart.to_dict()  # valida contra el esquema de Vega-Lite
                self.assertIn("title", spec)

    def test_colors_follow_the_entity(self):
        """El color de una fuente no cambia aunque cambie el filtro (nunca por posición)."""
        cx = sample.insight("insight_cross")
        a = charts.patterns_bar(cx).to_dict()
        b = charts.patterns_bar(cx[cx.pattern != "Simultáneo"]).to_dict()
        scale = lambda s: re.findall(r"'domain': \[[^\]]*\], 'range': \[[^\]]*\]", str(s))
        self.assertEqual(scale(a), scale(b))

    def test_never_dual_axis(self):
        for name, chart in self.specs().items():
            with self.subTest(name):
                self.assertNotIn("'resolve': {'scale': {'y': 'independent'", str(chart.to_dict()))


class App(unittest.TestCase):
    def test_all_tabs_render_without_errors(self):
        from streamlit.testing.v1 import AppTest

        at = AppTest.from_file(str(HERE / "app.py"), default_timeout=120).run()
        self.assertFalse(at.exception, [e.value for e in at.exception])
        self.assertEqual(len(at.tabs), 9)
        self.assertTrue(any("sintéticos" in e.value for e in at.error), "el modo de muestra debe avisarse")
        for sb in at.selectbox:
            sb.select(sb.options[-1])
        at.run()
        self.assertFalse(at.exception)

    def test_without_databases_every_section_degrades_gracefully(self):
        """Sin bases (aquí: sin credenciales) cada sección avisa y la página sigue en pie."""
        from streamlit.testing.v1 import AppTest

        saved = {k: os.environ.pop(k, None) for k in ("MONGO_ANALYST_PASSWORD", "CASSANDRA_WEB_PASSWORD", "NEO4J_PASSWORD")}
        os.environ["TW_SAMPLE"] = "0"
        try:
            at = AppTest.from_file(str(HERE / "app.py"), default_timeout=120).run()
            self.assertFalse(at.exception, [e.value for e in at.exception])
            self.assertEqual(len(at.tabs), 9)
            self.assertGreaterEqual(len(at.warning), 9)
            self.assertTrue(all("No se pudo leer" in w.value for w in at.warning))
        finally:
            os.environ["TW_SAMPLE"] = "1"
            os.environ.update({k: v for k, v in saved.items() if v is not None})


class Report(unittest.TestCase):
    def test_report_writes_figures_and_readme_block(self):
        import importlib

        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            (repo / "README.md").write_text("antes\n<!-- resultados:inicio -->\nviejo\n<!-- resultados:fin -->\ndespués\n")
            os.environ["TW_REPO"] = str(repo)
            import report
            importlib.reload(report)
            report.main()
            out = repo / "docs" / "resultados"
            pngs = sorted(p.name for p in out.glob("*.png"))
            self.assertGreaterEqual(len(pngs), 10, pngs)
            for p in out.glob("*.png"):
                self.assertTrue(p.read_bytes().startswith(b"\x89PNG"))
                self.assertTrue((out / (p.stem + ".csv")).exists())
            readme = (repo / "README.md").read_text()
            self.assertTrue(readme.startswith("antes\n") and readme.endswith("después\n"))
            self.assertNotIn("viejo", readme)
            for section in ["Narrativas con aumentos", "casi idénticas", "Wikipedia", "plataformas", "Tono", "revisión humana", "Trazabilidad"]:
                self.assertIn(section, readme)
            self.assertNotIn("Sin datos suficientes", readme)
            # Las cadenas de trazabilidad nunca llevan el texto de una publicación
            self.assertNotIn("(texto sintético)", (out / "trazabilidad.md").read_text())


if __name__ == "__main__":
    unittest.main()
