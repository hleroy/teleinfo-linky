import io
import logging
import socket
import struct
import sys
import threading

import pytest

from teleinfo_linky import __main__ as principal
from teleinfo_linky.journal import GestionnaireJournald, encoder, journaliser_exceptions, priorite


def _decoder(datagramme):
    """Décode un datagramme du protocole natif de journald en dictionnaire."""
    champs = {}
    while datagramme:
        ligne, _, reste = datagramme.partition(b'\n')
        if b'=' in ligne:
            cle, _, valeur = ligne.partition(b'=')
            datagramme = reste
        else:
            cle = ligne
            longueur = struct.unpack('<Q', reste[:8])[0]
            valeur = reste[8:8 + longueur]
            assert reste[8 + longueur:9 + longueur] == b'\n'
            datagramme = reste[9 + longueur:]
        champs[cle.decode()] = valeur.decode()
    return champs


@pytest.fixture
def journald(tmp_path):
    """Fausse socket journald qui reçoit les datagrammes."""
    chemin = str(tmp_path / 'j.sock')
    serveur = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    serveur.bind(chemin)
    serveur.settimeout(1)
    yield chemin, serveur
    serveur.close()


@pytest.fixture
def logger():
    logger = logging.getLogger('test_journal')
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    yield logger
    for gestionnaire in list(logger.handlers):
        logger.removeHandler(gestionnaire)
        gestionnaire.close()


def _gestionnaire(logger, chemin):
    stderr = io.StringIO()
    gestionnaire = GestionnaireJournald(chemin, logging.StreamHandler(stderr))
    gestionnaire.setFormatter(logging.Formatter('%(message)s'))
    logger.addHandler(gestionnaire)
    return stderr


def test_encodage_valeur_simple():
    assert encoder([('MESSAGE', 'Téléinfo : ok'), ('PRIORITY', 6)]) == \
        'MESSAGE=Téléinfo : ok\nPRIORITY=6\n'.encode()


def test_encodage_valeur_multiligne():
    valeur = 'Erreur\nTraceback'.encode()
    assert encoder([('MESSAGE', 'Erreur\nTraceback'), ('PRIORITY', 3)]) == \
        b'MESSAGE\n' + struct.pack('<Q', len(valeur)) + valeur + b'\nPRIORITY=3\n'


def test_priorites():
    assert priorite(logging.CRITICAL) == 2
    assert priorite(logging.ERROR) == 3
    assert priorite(logging.WARNING) == 4
    assert priorite(logging.INFO) == 6
    assert priorite(logging.DEBUG) == 7


def test_message_envoye_a_journald(journald, logger):
    chemin, serveur = journald
    stderr = _gestionnaire(logger, chemin)
    logger.warning('Prometheus : %d trame(s) écartée(s)', 3)
    champs = _decoder(serveur.recv(65536))
    assert champs == {
        'MESSAGE': 'Prometheus : 3 trame(s) écartée(s)',
        'PRIORITY': '4',
        'SYSLOG_IDENTIFIER': 'teleinfo-linky',
        'COMPOSANT': 'Prometheus',
    }
    assert stderr.getvalue() == ''


def test_message_sans_composant(journald, logger):
    chemin, serveur = journald
    _gestionnaire(logger, chemin)
    logger.info('Démarrage de Téléinfo Linky')
    champs = _decoder(serveur.recv(65536))
    assert champs['PRIORITY'] == '6'
    assert 'COMPOSANT' not in champs


def test_trace_en_une_seule_entree(journald, logger):
    chemin, serveur = journald
    _gestionnaire(logger, chemin)
    try:
        raise ValueError('oups')
    except ValueError:
        logger.error('InfluxDB : erreur inattendue', exc_info=True)
    champs = _decoder(serveur.recv(65536))
    assert champs['PRIORITY'] == '3'
    assert champs['COMPOSANT'] == 'InfluxDB'
    assert champs['MESSAGE'].startswith('InfluxDB : erreur inattendue\nTraceback (most recent call last):\n')
    assert champs['MESSAGE'].endswith('ValueError: oups')


def test_secours_si_socket_absente(tmp_path, logger):
    stderr = _gestionnaire(logger, str(tmp_path / 'absente.sock'))
    logger.error('Téléinfo : erreur sur le port série')
    logger.info('Téléinfo : toujours là')
    assert stderr.getvalue() == ('ERROR: Téléinfo : erreur sur le port série\n'
                                 'INFO: Téléinfo : toujours là\n')


def test_secours_si_message_trop_long(journald, logger):
    chemin, serveur = journald
    stderr = _gestionnaire(logger, chemin)
    logger.error('x' * 10_000_000)
    assert stderr.getvalue() == 'ERROR: ' + 'x' * 10_000_000 + '\n'
    # La socket reste utilisable pour les messages suivants
    logger.info('Téléinfo : suite')
    assert _decoder(serveur.recv(65536))['MESSAGE'] == 'Téléinfo : suite'


@pytest.mark.parametrize('sous_systemd', [True, False])
def test_choix_du_gestionnaire(monkeypatch, sous_systemd):
    appels = []
    monkeypatch.setattr(principal, '_sortie_vers_journald', lambda: sous_systemd)
    monkeypatch.setattr(logging, 'basicConfig', lambda **kwargs: appels.append(kwargs))
    monkeypatch.setattr(sys, 'excepthook', sys.excepthook)
    monkeypatch.setattr(threading, 'excepthook', threading.excepthook)
    avant = sys.excepthook
    principal._configurer_journal()
    gestionnaires = appels[0].get('handlers', [])
    if sous_systemd:
        assert appels[0]['format'] == '%(message)s'
        assert [type(g) for g in gestionnaires] == [GestionnaireJournald]
        assert sys.excepthook is not avant
    else:
        assert appels[0]['format'] == '%(asctime)s %(levelname)s: %(message)s'
        assert gestionnaires == []
        assert sys.excepthook is avant
    for gestionnaire in gestionnaires:
        gestionnaire.close()


def test_exceptions_non_interceptees(monkeypatch, caplog):
    monkeypatch.setattr(sys, 'excepthook', sys.excepthook)
    monkeypatch.setattr(threading, 'excepthook', threading.excepthook)
    journaliser_exceptions()

    try:
        raise ValueError('oups')
    except ValueError:
        sys.excepthook(*sys.exc_info())

    def echec():
        raise RuntimeError('dans le thread')

    def arret():
        raise SystemExit(1)

    for cible in (echec, arret):
        thread = threading.Thread(target=cible, name='essai')
        thread.start()
        thread.join()

    assert [(r.levelname, r.getMessage(), r.exc_info[0]) for r in caplog.records] == [
        ('CRITICAL', 'Exception non interceptée', ValueError),
        ('CRITICAL', 'Exception non interceptée dans le thread essai', RuntimeError),
    ]
