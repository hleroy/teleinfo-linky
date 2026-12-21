import queue
from datetime import datetime, timezone

import pytest

import logging

from teleinfo_linky.config import Config
from teleinfo_linky.suivi import Suivi
from teleinfo_linky.tic import (DELAI_REOUVERTURE, decouper_groupe, lire_teleinfo, lire_trames,
                                 separer_horodatage, verifier_checksum)

# Groupes réels reçus d'un compteur Linky en mode historique (voir README)
GROUPES_HISTORIQUE = [
    'MOTDETAT 000000 B',
    'OPTARIF BASE 0',
    'ISOUSC 45 ?',
    'BASE 028563823 0',
    'PTEC TH.. $',
    'IINST 003 Z',
    'IMAX 090 H',
    'PAPP 00760 .',
]


def _checksum(data):
    return chr((sum(map(ord, data)) & 0x3F) + 0x20)


@pytest.mark.parametrize('groupe', GROUPES_HISTORIQUE)
def test_checksum_methode_1_groupes_reels(groupe):
    etiquette, valeur, separateur, checksum = decouper_groupe(groupe)
    assert verifier_checksum(etiquette, valeur, separateur, checksum, 1)


def test_checksum_errone():
    assert not verifier_checksum('BASE', '028563824', ' ', '0', 1)


def test_checksum_methode_2_inclut_le_separateur_final():
    # Mode standard : séparateur tabulation, somme jusqu'au second séparateur inclus
    checksum = _checksum('EAST\t012345678\t')
    groupe = f'EAST\t012345678\t{checksum}'
    assert verifier_checksum(*decouper_groupe(groupe), 2)
    assert checksum != _checksum('EAST\t012345678')
    assert not verifier_checksum(*decouper_groupe(groupe), 1)


def test_decouper_groupe_espace():
    assert decouper_groupe('BASE 028563823 0') == ('BASE', '028563823', ' ', '0')


def test_decouper_groupe_tabulation():
    assert decouper_groupe('IRMS1\t003\t3') == ('IRMS1', '003', '\t', '3')


class FausseLiaisonSerie:
    """Renvoie les lignes données, puis lève EOFError."""

    def __init__(self, lignes):
        self.lignes = list(lignes)

    def readline(self):
        if not self.lignes:
            raise EOFError
        return self.lignes.pop(0)


def _trame_brute(groupes):
    """Découpe une trame STX ... ETX en lignes, comme le fait readline()."""
    flux = b'\x02' + b''.join(b'\n' + g.encode('ascii') + b'\r' for g in groupes) + b'\x03'
    return flux


def _lignes(flux):
    lignes, debut = [], 0
    while True:
        fin = flux.find(b'\n', debut)
        if fin < 0:
            if debut < len(flux):
                lignes.append(flux[debut:])
            return lignes
        lignes.append(flux[debut:fin + 1])
        debut = fin + 1


def test_lire_trames_etiquettes_retenues_et_checksum():
    horodatage = datetime(2026, 11, 23, 12, 0, tzinfo=timezone.utc)
    groupes = list(GROUPES_HISTORIQUE)
    groupes[5] = 'IINST 004 Z'  # somme de contrôle erronée : IINST ignorée
    # Une demi-trame avant le premier STX, puis deux trames complètes
    flux = b'PAPP 00760 .\r\x03' + _trame_brute(groupes) + _trame_brute(GROUPES_HISTORIQUE) + b'\n'
    serie = FausseLiaisonSerie(_lignes(flux))

    trames = []
    with pytest.raises(EOFError):
        for trame in lire_trames(serie, ('ISOUSC', 'BASE', 'IINST'), 1, horloge=lambda: horodatage):
            trames.append(trame)

    assert [t.valeurs for t in trames] == [
        {'ISOUSC': 45, 'BASE': 28563823},
        {'ISOUSC': 45, 'BASE': 28563823, 'IINST': 3},
    ]
    assert all(t.horodatage == horodatage for t in trames)


def test_lire_trames_groupe_illisible_ne_bloque_pas():
    flux = _trame_brute(['BASE 028563823 0', '', 'ISOUSC 45 ?']) + b'\n'
    serie = FausseLiaisonSerie(_lignes(b'\x02\n' + flux))
    trames = []
    with pytest.raises(EOFError):
        for trame in lire_trames(serie, ('ISOUSC', 'BASE'), 1):
            trames.append(trame)
    assert trames[0].valeurs == {'BASE': 28563823, 'ISOUSC': 45}


def test_checksum_espace_conserve():
    # La somme de contrôle de « IINST 009 » est un espace (0x20)
    serie = FausseLiaisonSerie(_lignes(_trame_brute(['IINST 009  ']) + b'\n'))
    with pytest.raises(EOFError):
        trames = []
        for trame in lire_trames(serie, ('IINST',), 1):
            trames.append(trame)
    assert trames[0].valeurs == {'IINST': 9}


def test_dernier_groupe_de_la_trame_lu():
    # Le dernier groupe partage sa ligne avec ETX et le STX de la trame suivante
    flux = _trame_brute(['ISOUSC 45 ?', 'BASE 028563823 0']) + _trame_brute(['ISOUSC 45 ?']) + b'\n'
    serie = FausseLiaisonSerie(_lignes(flux))
    trames = []
    with pytest.raises(EOFError):
        for trame in lire_trames(serie, ('ISOUSC', 'BASE'), 1):
            trames.append(trame)
    assert trames[0].valeurs == {'ISOUSC': 45, 'BASE': 28563823}


def _lire(groupes, etiquettes, methode=1):
    """Renvoie les valeurs de la première trame formée des groupes donnés."""
    serie = FausseLiaisonSerie(_lignes(_trame_brute(groupes) + b'\n'))
    trames = []
    with pytest.raises(EOFError):
        for trame in lire_trames(serie, etiquettes, methode):
            trames.append(trame)
    return trames[0].valeurs


def _groupe_standard(etiquette, *champs):
    """Groupe du mode standard : champs séparés par HT, somme de contrôle méthode 2."""
    data = '\t'.join((etiquette,) + champs) + '\t'
    return data + _checksum(data)


def test_etiquettes_textuelles():
    # Trame Tempo (issue #3). La somme de contrôle de « PTEC HP.. » est un espace.
    groupes = ['OPTARIF BBR( S', 'PTEC HP..  ', 'DEMAIN ---- "', 'HHPHC A ,', 'IINST 009  ']
    valeurs = _lire(groupes, ('OPTARIF', 'PTEC', 'DEMAIN', 'HHPHC', 'IINST'))
    assert valeurs == {'OPTARIF': 'BBR(', 'PTEC': 'HP..', 'DEMAIN': '----', 'HHPHC': 'A', 'IINST': 9}


def test_etiquette_textuelle_mode_standard_sans_bourrage():
    valeurs = _lire([_groupe_standard('LTARF', '  HEURE  PLEINE  '), _groupe_standard('EAST', '012345678')],
                    ('LTARF', 'EAST'), 2)
    assert valeurs == {'LTARF': 'HEURE  PLEINE', 'EAST': 12345678}


def test_groupes_horodates_mode_standard():
    groupes = [
        _groupe_standard('DATE', 'H261124221000', ''),
        _groupe_standard('SMAXSN', 'H261124083512', '05420'),
        _groupe_standard('SMAXSN-1', 'H261123191204', '06130'),
        _groupe_standard('SINSTS', '01250'),
    ]
    valeurs = _lire(groupes, ('DATE', 'SMAXSN', 'SMAXSN-1', 'SINSTS'), 2)
    # DATE ne contient que son horodatage : aucune valeur
    assert valeurs == {'SMAXSN': 5420, 'SMAXSN-1': 6130, 'SINSTS': 1250}


def test_groupe_horodate_checksum_inclut_horodatage():
    data = 'SMAXSN\tH261124083512\t05420\t'
    faux = _checksum('SMAXSN\t05420\t')  # somme de contrôle calculée sans l'horodatage
    assert faux != _checksum(data)
    assert _lire([data + faux], ('SMAXSN',), 2) == {}


def test_separer_horodatage_mode_historique_inchange():
    assert separer_horodatage('028563823', ' ') == '028563823'
    assert separer_horodatage('H261124083512\t05420', '\t') == '05420'
    assert separer_horodatage('H261124221000\t', '\t') == ''


class FauxPort:
    """Remplace serial.Serial le temps d'une ouverture : renvoie les lignes données, ou lève
    l'exception rencontrée dans la liste."""

    def __init__(self, lignes):
        self.lignes = lignes

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def readline(self):
        ligne = self.lignes.pop(0)
        if isinstance(ligne, Exception):
            raise ligne
        return ligne


def test_port_rouvert_apres_erreur_de_lecture(monkeypatch):
    """Une erreur de lecture rouvre le port sans quitter : les trames déjà reçues restent dans
    la file d'envoi. Le programme s'arrête seulement si le port ne peut plus être ouvert."""
    serial = pytest.importorskip('serial')
    flux = _lignes(_trame_brute(['BASE 028563823 0']) + b'\n')
    erreur = serial.SerialException('device reports readiness to read but returned no data')
    sessions = [flux[:2] + [erreur], flux + [erreur]]
    ouvertures = []

    def ouvrir(**kwargs):
        ouvertures.append(kwargs)
        if not sessions:
            raise serial.SerialException(2, 'No such file or directory')
        return FauxPort(sessions.pop(0))

    monkeypatch.setattr(serial, 'Serial', ouvrir)
    config = Config(debug=False, location='Paris', legacy_mode=True, checksum_method=1, keys=('BASE',),
                    stty_port='/dev/ttyAMA0', influxdb=None, prometheus=None)
    file = queue.Queue()
    attentes = []
    suivi = Suivi()
    with pytest.raises(SystemExit) as exc:
        lire_teleinfo(config, [file], suivi, attendre=attentes.append)

    assert exc.value.code == 1
    assert len(ouvertures) == 3       # deux ouvertures réussies, la troisième échoue
    assert ouvertures[0]['baudrate'] == 1200
    assert attentes == [DELAI_REOUVERTURE, DELAI_REOUVERTURE]
    assert [file.get_nowait().valeurs for _ in range(2)] == [{'BASE': 28563823}] * 2
    assert suivi._recues == 2


def _toutes(flux, etiquettes, methode=1):
    """Renvoie les valeurs de toutes les trames lues dans le flux."""
    serie = FausseLiaisonSerie(_lignes(flux))
    trames = []
    with pytest.raises(EOFError):
        for trame in lire_trames(serie, etiquettes, methode):
            trames.append(trame.valeurs)
    return trames


def test_etiquettes_partagees_entre_trames():
    """Chaque trame réutilise la même chaîne par étiquette : moins de mémoire en attente."""
    trame = _trame_brute(['BASE 028563823 0'])
    premiere, seconde = _toutes(trame + trame + b'\n', ('BASE',))
    assert premiere == seconde == {'BASE': 28563823}
    assert next(iter(premiere)) is next(iter(seconde))


def test_stx_mal_recu_ignore():
    """Un octet 0x02 au milieu d'une ligne (UART en cours de synchronisation) n'est pas un début
    de trame : sinon la fin de la trame en cours formerait une fausse trame vide."""
    flux = b'IIN\x02T 003 Z\r\nMOTDETAT 000000 B\r\x03' + _trame_brute(['BASE 028563823 0']) + b'\n'
    assert _toutes(flux, ('BASE',)) == [{'BASE': 28563823}]


def test_premiere_trame_annoncee(caplog):
    caplog.set_level(logging.INFO)
    groupes = list(GROUPES_HISTORIQUE)
    groupes[5] = 'IINST 004 Z'  # somme de contrôle erronée : IINST vue mais non retenue
    _toutes(_trame_brute(groupes) + _trame_brute(groupes) + b'\n', ('BASE', 'IINST', 'ISOUSC', 'ADPS'))
    messages = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert messages[1:] == [
        'Téléinfo : première trame reçue (BASE, ISOUSC)',
        'Téléinfo : étiquette(s) absente(s) de la trame : ADPS',
    ]


def test_aucune_etiquette_signalee_a_la_deuxieme_trame(caplog):
    # Étiquettes du mode standard avec un compteur en mode historique
    flux = _trame_brute(GROUPES_HISTORIQUE) * 3 + b'\n'
    assert _toutes(flux, ('EAST', 'SINSTS')) == [{}, {}, {}]
    avertissements = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert avertissements == ['Téléinfo : trames reçues, mais aucune des étiquettes de linky.keys n\'y figure : '
                              'vérifiez linky.keys et linky.legacy_mode']
    assert 'première trame reçue' not in caplog.text
