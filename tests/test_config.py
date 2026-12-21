from pathlib import Path

import pytest

from teleinfo_linky.config import DEFAULT_KEYS, DEFAULT_MAX_AGE, analyser, charger

LINKY = {'location': 'Paris', 'legacy_mode': True}
RASPBERRY = {'stty_port': '/dev/ttyAMA0'}


def test_ancien_fichier_sans_section_prometheus():
    # Fichier de configuration de la version 1.0.0
    cfg = {
        'debug': False,
        'linky': {**LINKY, 'checksum_method': 1, 'keys': ['ISOUSC', 'BASE', 'IINST']},
        'raspberry': RASPBERRY,
        'influxdb': {'send_data': True, 'url': 'https://influx', 'bucket': 'teleinfo',
                     'token': 'secret', 'org': 'maison'},
    }
    config = analyser(cfg)
    assert config.influxdb.url == 'https://influx'
    assert config.influxdb.bucket == 'teleinfo'
    assert config.prometheus is None
    assert config.keys == ('ISOUSC', 'BASE', 'IINST')


def test_exemple_de_configuration():
    config = charger(str(Path(__file__).parent.parent / 'config.example.yml'))
    assert config.influxdb is None
    assert config.prometheus is None


def test_prometheus_seul_sans_section_influxdb():
    cfg = {'linky': LINKY, 'raspberry': RASPBERRY,
           'prometheus': {'send_data': True, 'url': 'https://prom/api/v1/write',
                          'username': 'linky', 'password': 'secret'}}
    config = analyser(cfg)
    assert config.influxdb is None
    assert config.prometheus.url == 'https://prom/api/v1/write'
    assert config.prometheus.push_interval == 10
    assert config.prometheus.max_age == DEFAULT_MAX_AGE
    assert config.keys == DEFAULT_KEYS
    assert config.checksum_method == 1


def test_section_vide_desactivee():
    cfg = {'linky': LINKY, 'raspberry': RASPBERRY, 'influxdb': None, 'prometheus': {'send_data': False}}
    config = analyser(cfg)
    assert config.influxdb is None and config.prometheus is None


def test_cle_manquante(caplog):
    cfg = {'linky': LINKY, 'raspberry': RASPBERRY, 'influxdb': {'send_data': True, 'url': 'x'}}
    with pytest.raises(SystemExit):
        analyser(cfg)
    assert "il manque la clé 'bucket'" in caplog.text


@pytest.mark.parametrize('intervalle', [0, -5, 'dix', True, float('inf'), float('nan'), 1e300, 3601])
def test_push_interval_invalide(intervalle):
    cfg = {'linky': LINKY, 'raspberry': RASPBERRY,
           'prometheus': {'send_data': True, 'url': 'x', 'push_interval': intervalle}}
    with pytest.raises(SystemExit):
        analyser(cfg)


def test_max_age():
    cfg = {'linky': LINKY, 'raspberry': RASPBERRY,
           'prometheus': {'send_data': True, 'url': 'x', 'max_age': 86400}}
    assert analyser(cfg).prometheus.max_age == 86400


@pytest.mark.parametrize('age', [0, -5, 'un jour', True, float('inf'), float('nan')])
def test_max_age_invalide(age, caplog):
    cfg = {'linky': LINKY, 'raspberry': RASPBERRY,
           'prometheus': {'send_data': True, 'url': 'x', 'max_age': age}}
    with pytest.raises(SystemExit):
        analyser(cfg)
    assert 'prometheus.max_age doit être un nombre de secondes positif' in caplog.text


def test_max_age_superieur_a_push_interval(caplog):
    cfg = {'linky': LINKY, 'raspberry': RASPBERRY,
           'prometheus': {'send_data': True, 'url': 'x', 'push_interval': 60, 'max_age': 60}}
    with pytest.raises(SystemExit):
        analyser(cfg)
    assert ('prometheus.max_age (60 secondes) doit être supérieur à prometheus.push_interval '
            '(60 secondes)') in caplog.text


def test_max_age_par_defaut_inferieur_a_push_interval(caplog):
    cfg = {'linky': LINKY, 'raspberry': RASPBERRY,
           'prometheus': {'send_data': True, 'url': 'x', 'push_interval': 3500}}
    with pytest.raises(SystemExit):
        analyser(cfg)
    assert 'prometheus.max_age (3000 secondes par défaut)' in caplog.text


def test_max_age_infini_dans_le_fichier(tmp_path):
    chemin = tmp_path / 'config.yml'
    chemin.write_text('linky: {location: Paris, legacy_mode: true}\n'
                      'raspberry: {stty_port: /dev/ttyAMA0}\n'
                      'prometheus: {send_data: true, url: x, max_age: .inf}\n')
    with pytest.raises(SystemExit):
        charger(str(chemin))


def test_fichier_absent(tmp_path, caplog):
    with pytest.raises(SystemExit):
        charger(str(tmp_path / 'config.yml'))
    assert 'Il manque le fichier de configuration' in caplog.text


def test_erreur_de_syntaxe(tmp_path, caplog):
    chemin = tmp_path / 'config.yml'
    chemin.write_text('linky:\n  location: [\n')
    with pytest.raises(SystemExit):
        charger(str(chemin))
    assert 'erreur de syntaxe' in caplog.text
