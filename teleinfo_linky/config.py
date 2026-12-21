"""Lecture et validation du fichier de configuration config.yml."""

import logging
import math
from dataclasses import dataclass
from typing import Optional, Tuple

import yaml

DEFAULT_KEYS = ('ISOUSC', 'BASE', 'IINST',)
DEFAULT_CHECKSUM_METHOD = 1
DEFAULT_PUSH_INTERVAL = 10
# Au-delà, time.sleep() peut échouer (OverflowError), et les trames attendraient trop longtemps
MAX_PUSH_INTERVAL = 3600
# Sans fenêtre « out of order », Prometheus refuse les échantillons de plus d'une heure (par
# rapport au plus récent qu'il a reçu). La marge de 10 minutes couvre le décalage d'horloge et la
# durée de l'envoi.
DEFAULT_MAX_AGE = 3000


@dataclass(frozen=True)
class ConfigInfluxDB:
    url: str
    bucket: str
    token: Optional[str]
    org: Optional[str]


@dataclass(frozen=True)
class ConfigPrometheus:
    url: str
    username: Optional[str]
    password: Optional[str]
    push_interval: float
    max_age: float = DEFAULT_MAX_AGE   # Âge maximal des trames envoyées, en secondes


@dataclass(frozen=True)
class Config:
    debug: bool
    location: str
    legacy_mode: bool
    checksum_method: int
    keys: Tuple[str, ...]
    stty_port: str
    influxdb: Optional[ConfigInfluxDB]        # None si l'envoi vers InfluxDB est désactivé
    prometheus: Optional[ConfigPrometheus]    # None si l'envoi vers Prometheus est désactivé


def _secondes_valides(valeur):
    """Nombre de secondes positif et fini : YAML lit .inf et .nan comme des nombres."""
    return (isinstance(valeur, (int, float)) and not isinstance(valeur, bool)
            and math.isfinite(valeur) and valeur > 0)


def lire_fichier(chemin):
    """Lit le fichier YAML et renvoie son contenu. Quitte le programme en cas d'erreur."""
    try:
        with open(chemin, 'r') as f:
            return yaml.load(f, Loader=yaml.SafeLoader)
    except FileNotFoundError:
        logging.error(f'Il manque le fichier de configuration {chemin}')
        raise SystemExit(1)
    except yaml.YAMLError as exc:
        logging.error('Le fichier de configuration comporte une erreur de syntaxe')
        if hasattr(exc, 'problem_mark'):
            mark = exc.problem_mark
            logging.error(f'La position de l\'erreur semble être en ligne {mark.line+1} colonne {mark.column+1}')
        raise SystemExit(1)
    except (OSError, IOError):
        logging.error(f'Erreur de lecture du fichier {chemin}. Vérifiez les permissions ?')
        raise SystemExit(1)
    except Exception:
        logging.critical('Erreur lors de la lecture du fichier de configuration', exc_info=True)
        raise SystemExit(1)


def analyser(cfg):
    """Transforme le contenu du fichier de configuration en objet Config.

    Les sections influxdb et prometheus sont facultatives : une section absente
    équivaut à send_data: false. Quitte le programme en cas d'erreur.
    """
    try:
        cfg = cfg or {}
        influxdb = cfg.get('influxdb') or {}
        prometheus = cfg.get('prometheus') or {}

        config_influxdb = None
        if influxdb.get('send_data', False):
            config_influxdb = ConfigInfluxDB(
                url=influxdb['url'],
                bucket=influxdb['bucket'],
                token=influxdb['token'],
                org=influxdb['org'],
            )

        config_prometheus = None
        if prometheus.get('send_data', False):
            push_interval = prometheus.get('push_interval', DEFAULT_PUSH_INTERVAL)
            if not _secondes_valides(push_interval) or push_interval > MAX_PUSH_INTERVAL:
                logging.error('Erreur : prometheus.push_interval doit être un nombre de secondes positif, '
                              f'au plus {MAX_PUSH_INTERVAL}')
                raise SystemExit(1)
            max_age = prometheus.get('max_age', DEFAULT_MAX_AGE)
            if not _secondes_valides(max_age):
                logging.error('Erreur : prometheus.max_age doit être un nombre de secondes positif')
                raise SystemExit(1)
            if max_age <= push_interval:
                logging.error(f'Erreur : prometheus.max_age ({max_age} secondes'
                              f'{" par défaut" if "max_age" not in prometheus else ""}) doit être '
                              f'supérieur à prometheus.push_interval ({push_interval} secondes)')
                raise SystemExit(1)
            config_prometheus = ConfigPrometheus(
                url=prometheus['url'],
                username=prometheus.get('username'),
                password=prometheus.get('password'),
                push_interval=push_interval,
                max_age=max_age,
            )

        return Config(
            debug=cfg.get('debug', False),
            location=cfg['linky']['location'],
            legacy_mode=cfg['linky']['legacy_mode'],
            checksum_method=cfg['linky'].get('checksum_method', DEFAULT_CHECKSUM_METHOD),
            keys=tuple(cfg['linky'].get('keys', DEFAULT_KEYS)),
            stty_port=cfg['raspberry']['stty_port'],
            influxdb=config_influxdb,
            prometheus=config_prometheus,
        )
    except KeyError as exc:
        logging.error(f'Erreur : il manque la clé {exc} dans le fichier de configuration')
        raise SystemExit(1)
    except SystemExit:
        raise
    except Exception:
        logging.critical('Erreur lors de la lecture du fichier de configuration', exc_info=True)
        raise SystemExit(1)


def charger(chemin='config.yml'):
    """Lit et valide le fichier de configuration."""
    return analyser(lire_fichier(chemin))
