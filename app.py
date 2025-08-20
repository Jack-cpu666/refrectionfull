import os
import uuid
from uuid import UUID
import time
import json
import asyncio
import hashlib
import hmac
import logging
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any, Set
from urllib.parse import urlencode, quote, urlparse, parse_qs
import re
from collections import defaultdict
import secrets
from functools import lru_cache
import site_info
import spotify_signer
from pytube import Search

BASE_URL = os.getenv("BASE_URL", "https://streambeatz.com")
STRIPE_SECRET_KEY = os.getenv("STRIPE_SECRET_KEY", "sk_test_YOUR_STRIPE_SECRET_KEY")
STRIPE_WEBHOOK_SECRET = os.getenv("STRIPE_WEBHOOK_SECRET", "whsec_YOUR_WEBHOOK_SECRET")
SPOTIFY_CLIENT_ID = os.getenv("SPOTIFY_CLIENT_ID", "YOUR_SPOTIFY_CLIENT_ID")
SPOTIFY_CLIENT_SECRET = os.getenv("SPOTIFY_CLIENT_SECRET", "YOUR_SPOTIFY_CLIENT_SECRET")
TWITCH_CLIENT_ID = os.getenv("TWITCH_CLIENT_ID", "YOUR_TWITCH_CLIENT_ID")
TWITCH_CLIENT_SECRET = os.getenv("TWITCH_CLIENT_SECRET", "YOUR_TWITCH_CLIENT_SECRET")
DISCORD_CLIENT_ID = os.getenv("DISCORD_CLIENT_ID", "YOUR_DISCORD_CLIENT_ID")
DISCORD_CLIENT_SECRET = os.getenv("DISCORD_CLIENT_SECRET", "YOUR_DISCORD_CLIENT_SECRET")
DISCORD_REDIRECT_URI = os.getenv("DISCORD_REDIRECT_URI", f"{BASE_URL}/auth/discord/callback")
SESSION_SECRET = os.getenv("SESSION_SECRET", "YOUR_RANDOM_SESSION_SECRET_KEY_HERE")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://username:password@hostname:port/database")
REDIS_URL = os.getenv("REDIS_URL", "")
DEBUG = os.getenv("DEBUG", "True").lower() == "true"
FREE_REQUEST_LIMIT = int(os.getenv("FREE_REQUEST_LIMIT", "10000000"))
FREE_REQUEST_WINDOW_SECONDS = int(os.getenv("FREE_REQUEST_WINDOW_SECONDS", "86400"))
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "streambeatzAdmin2024!")
YOUTUBE_API_KEY = os.getenv("YOUTUBE_API_KEY", "YOUR_YOUTUBE_API_KEY")

from fastapi import FastAPI, Depends, WebSocket, WebSocketDisconnect, HTTPException, Request, Response, Form, Query, BackgroundTasks, File, UploadFile
from fastapi.responses import HTMLResponse, RedirectResponse, PlainTextResponse, JSONResponse, StreamingResponse, FileResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, validator, Field, ValidationError
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import declarative_base, relationship, selectinload
from sqlalchemy import text, Column, String, Boolean, Integer, Float, DateTime, ForeignKey, Text, select, update, delete, func, and_, or_, Index, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID, JSONB, ARRAY
import httpx
import stripe
import qrcode
from io import BytesIO
import base64
from itsdangerous import URLSafeTimedSerializer
from passlib.context import CryptContext
from email_validator import validate_email, EmailNotValidError
from mutagen import File as MutagenFile
from mutagen.mp3 import MP3
from mutagen.wave import WAVE
from mutagen.mp4 import MP4
from mutagen.flac import FLAC
from mutagen.oggvorbis import OggVorbis

try:
    import redis.asyncio as redis
    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False

stripe.api_key = STRIPE_SECRET_KEY
signer = URLSafeTimedSerializer(SESSION_SECRET)
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

logging.basicConfig(level=logging.INFO if DEBUG else logging.WARNING)
logger = logging.getLogger(__name__)

# Suppress pytube search warnings about unexpected renderers
pytube_logger = logging.getLogger('pytube.contrib.search')
pytube_logger.setLevel(logging.ERROR)

if DATABASE_URL and DATABASE_URL.startswith('postgresql'):
    engine = create_async_engine(DATABASE_URL, echo=False, pool_size=20, max_overflow=40, pool_pre_ping=True)
    AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False)
    DB_AVAILABLE = True
else:
    engine = None
    AsyncSessionLocal = None
    DB_AVAILABLE = False
    logger.warning("Database not available, using in-memory fallback")

if REDIS_AVAILABLE and REDIS_URL:
    redis_client = redis.from_url(REDIS_URL, decode_responses=True)
    REDIS_AVAILABLE = True
else:
    redis_client = None
    REDIS_AVAILABLE = False
    logger.warning("Redis not available, using in-memory fallback")

Base = declarative_base()

class User(Base):
    __tablename__ = "users"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    username = Column(String(50), unique=True, nullable=False, index=True)
    email = Column(String(255), unique=True, index=True)
    password_hash = Column(String(255))
    display_name = Column(String(100), nullable=False)
    role = Column(String(20), default="viewer")
    avatar_url = Column(Text)
    banner_url = Column(Text)
    
    twitch_username = Column(String(50), unique=True)
    youtube_username = Column(String(50), unique=True)
    tiktok_username = Column(String(50), unique=True)
    stream_url = Column(String(500))
    
    bio = Column(Text)
    favorite_songs = Column(Text)
    social_links = Column(JSONB, default=dict)
    stream_schedule = Column(JSONB, default=dict)
    
    is_live = Column(Boolean, default=False)
    is_verified = Column(Boolean, default=False)
    is_partner = Column(Boolean, default=False)
    email_verified = Column(Boolean, default=False)
    two_factor_enabled = Column(Boolean, default=False)
    two_factor_secret = Column(String(32))
    
    last_seen = Column(DateTime, default=datetime.utcnow)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    balance_cents = Column(Integer, default=0)
    total_earned_cents = Column(Integer, default=0)
    lifetime_tips_received = Column(Integer, default=0)
    lifetime_requests_received = Column(Integer, default=0)
    
    discord_id = Column(String(50), unique=True)
    google_id = Column(String(50), unique=True)
    
    spotify_access_token = Column(Text)
    spotify_refresh_token = Column(Text)
    spotify_token_expires_at = Column(DateTime)
    
    tos_accepted_at = Column(DateTime)
    tos_version = Column(String(10), default="1.0")
    
    referral_code = Column(String(20), unique=True)
    referred_by_code = Column(String(20))
    referral_bonus_percent = Column(Integer, default=0)
    referral_earnings_cents = Column(Integer, default=0)
    
    theme_preferences = Column(JSONB, default=dict)
    notification_preferences = Column(JSONB, default=dict)
    privacy_settings = Column(JSONB, default=dict)
    
    viewer_level = Column(Integer, default=1)
    viewer_xp = Column(Integer, default=0)
    achievements = Column(JSONB, default=list)
    badges = Column(JSONB, default=list)
    
    __table_args__ = (
        Index('idx_user_role_live', 'role', 'is_live'),
        Index('idx_user_referral', 'referral_code'),
    )
    
    streamer_settings = relationship("StreamerSettings", back_populates="user", uselist=False, cascade="all, delete-orphan")
    requests = relationship("SongRequest", foreign_keys="SongRequest.streamer_id", back_populates="streamer", cascade="all, delete-orphan")
    submitted_requests = relationship("SongRequest", foreign_keys="SongRequest.submitter_user_id", back_populates="submitter")
    withdrawals = relationship("Withdrawal", back_populates="user", cascade="all, delete-orphan")
    notifications = relationship("Notification", back_populates="user", cascade="all, delete-orphan")
    playlists = relationship("Playlist", back_populates="user", cascade="all, delete-orphan")
    request_votes = relationship("RequestVote", back_populates="user", cascade="all, delete-orphan")
    
    following = relationship(
        "UserFollow", 
        foreign_keys="UserFollow.follower_id",
        back_populates="follower",
        cascade="all, delete-orphan"
    )
    followers = relationship(
        "UserFollow",
        foreign_keys="UserFollow.following_id", 
        back_populates="following_user",
        cascade="all, delete-orphan"
    )

class StreamerSettings(Base):
    __tablename__ = "streamer_settings"
    
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), primary_key=True)
    accepting_requests = Column(Boolean, default=True)
    auto_accept_verified = Column(Boolean, default=False)
    
    min_tip_amount_cents = Column(Integer, default=100)
    max_queue_size = Column(Integer, default=100)
    max_requests_per_user = Column(Integer, default=3)
    
    avg_song_seconds = Column(Integer, default=210)
    max_song_seconds = Column(Integer, default=420)
    min_song_seconds = Column(Integer, default=30)
    
    allow_explicit = Column(Boolean, default=True)
    allow_duplicates = Column(Boolean, default=False)
    duplicate_cooldown_minutes = Column(Integer, default=60)
    
    auto_skip_after_seconds = Column(Integer, default=0)
    viewer_can_vote_skip = Column(Boolean, default=True)
    skip_vote_threshold = Column(Integer, default=3)
    
    banned_tracks = Column(JSONB, default=list)
    banned_artists = Column(JSONB, default=list)
    banned_genres = Column(JSONB, default=list)
    allowed_genres = Column(JSONB, default=list)
    
    priority_mode = Column(String(20), default="balanced")
    sub_priority_boost = Column(Float, default=1.5)
    
    # TODO: Re-enable after migration: hide_earnings_card = Column(Boolean, default=False)
    mod_priority_boost = Column(Float, default=2.0)
    
    request_cooldown_seconds = Column(Integer, default=300)
    sub_cooldown_seconds = Column(Integer, default=60)
    mod_cooldown_seconds = Column(Integer, default=0)
    
    overlay_theme = Column(String(50), default="default")
    overlay_settings = Column(JSONB, default=dict)
    
    chat_commands_enabled = Column(Boolean, default=True)
    custom_commands = Column(JSONB, default=dict)
    
    webhook_url = Column(String(500))
    webhook_events = Column(JSONB, default=list)
    
    user = relationship("User", back_populates="streamer_settings")

class SongRequest(Base):
    __tablename__ = "requests"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    streamer_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False, index=True)
    status = Column(String(20), default="pending", index=True)
    
    track_id = Column(String(100), nullable=False)
    track_name = Column(String(200), nullable=False)
    artist_name = Column(String(200), nullable=False)
    album_name = Column(String(200))
    duration_ms = Column(Integer, nullable=False)
    
    platform = Column(String(20), default="spotify")
    platform_url = Column(String(500))
    thumbnail_url = Column(String(500))
    preview_url = Column(String(500))
    
    submitter_display = Column(String(40), nullable=False)
    submitter_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), index=True)
    submitter_type = Column(String(20), default="viewer")
    
    is_paid = Column(Boolean, default=False, index=True)
    total_amount_cents = Column(Integer, default=0)
    priority_score = Column(Float, default=0.0, index=True)
    
    note = Column(Text)
    is_explicit = Column(Boolean, default=False)
    genres = Column(JSONB, default=list)
    
    vote_score = Column(Integer, default=0)
    skip_votes = Column(Integer, default=0)
    
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    started_at = Column(DateTime)
    played_at = Column(DateTime)
    skipped_at = Column(DateTime)
    
    play_count = Column(Integer, default=0)
    skip_reason = Column(String(50))
    
    __table_args__ = (
        Index('idx_request_queue', 'streamer_id', 'status', 'priority_score'),
        Index('idx_request_history', 'streamer_id', 'played_at'),
    )
    
    streamer = relationship("User", foreign_keys=[streamer_id], back_populates="requests")
    submitter = relationship("User", foreign_keys=[submitter_user_id], back_populates="submitted_requests")
    payments = relationship("Payment", back_populates="request", cascade="all, delete-orphan")
    votes = relationship("RequestVote", back_populates="request", cascade="all, delete-orphan")

class RequestVote(Base):
    __tablename__ = "request_votes"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    request_id = Column(UUID(as_uuid=True), ForeignKey("requests.id"), nullable=False)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False)
    vote_type = Column(String(20), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    
    __table_args__ = (
        UniqueConstraint('request_id', 'user_id', name='uq_request_user_vote'),
    )
    
    request = relationship("SongRequest", back_populates="votes")
    user = relationship("User", back_populates="request_votes")

class Playlist(Base):
    __tablename__ = "playlists"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False, index=True)
    name = Column(String(100), nullable=False)
    description = Column(Text)
    is_public = Column(Boolean, default=False)
    
    tracks = Column(JSONB, default=list)
    follower_count = Column(Integer, default=0)
    play_count = Column(Integer, default=0)
    
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    user = relationship("User", back_populates="playlists")

class Payment(Base):
    __tablename__ = "payments"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    request_id = Column(UUID(as_uuid=True), ForeignKey("requests.id"), nullable=False)
    amount_cents = Column(Integer, nullable=False)
    type = Column(String(20), nullable=False)
    status = Column(String(20), default="pending")
    stripe_session_id = Column(String(200))
    stripe_payment_intent = Column(String(200))
    created_at = Column(DateTime, default=datetime.utcnow)
    completed_at = Column(DateTime)
    
    request = relationship("SongRequest", back_populates="payments")

class UserFollow(Base):
    __tablename__ = "user_follows"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    follower_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False)
    following_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    notifications_enabled = Column(Boolean, default=True)
    
    __table_args__ = (
        UniqueConstraint('follower_id', 'following_id', name='uq_follower_following'),
        Index('idx_follow_following', 'following_id'),
    )
    
    follower = relationship("User", foreign_keys=[follower_id], back_populates="following")
    following_user = relationship("User", foreign_keys=[following_id], back_populates="followers")

class Notification(Base):
    __tablename__ = "notifications"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False, index=True)
    title = Column(String(100), nullable=False)
    message = Column(String(500), nullable=False)
    notification_type = Column(String(20), default="info")
    action_url = Column(String(200))
    icon = Column(String(50))
    is_read = Column(Boolean, default=False, index=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    read_at = Column(DateTime)
    
    user = relationship("User", back_populates="notifications")

class Withdrawal(Base):
    __tablename__ = "withdrawals"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False, index=True)
    amount_cents = Column(Integer, nullable=False)
    platform = Column(String(20), nullable=False)
    platform_identifier = Column(String(255), nullable=False)
    status = Column(String(20), default="pending", index=True)
    admin_notes = Column(Text)
    transaction_id = Column(String(100))
    fee_cents = Column(Integer, default=0)
    requested_at = Column(DateTime, default=datetime.utcnow)
    processed_at = Column(DateTime)
    
    user = relationship("User", back_populates="withdrawals")

class AdminLog(Base):
    __tablename__ = "admin_logs"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    ip_address = Column(String(45), nullable=False)
    user_agent = Column(String(500))
    action = Column(String(100), nullable=False)
    details = Column(JSONB, default=dict)
    success = Column(Boolean, nullable=False)
    password_level = Column(Integer)
    created_at = Column(DateTime, default=datetime.utcnow, index=True)

class AdminAttempts(Base):
    __tablename__ = "admin_attempts"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    ip_address = Column(String(45), unique=True, nullable=False)
    failed_attempts = Column(Integer, default=0)
    last_attempt = Column(DateTime, default=datetime.utcnow)
    locked_until = Column(DateTime)

class StreamerAnalytics(Base):
    __tablename__ = "streamer_analytics"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False)
    date = Column(DateTime, nullable=False)
    hour = Column(Integer)
    
    total_requests = Column(Integer, default=0)
    paid_requests = Column(Integer, default=0)
    free_requests = Column(Integer, default=0)
    skipped_requests = Column(Integer, default=0)
    
    revenue_cents = Column(Integer, default=0)
    tips_cents = Column(Integer, default=0)
    
    unique_requesters = Column(Integer, default=0)
    new_followers = Column(Integer, default=0)
    unfollowers = Column(Integer, default=0)
    
    avg_queue_size = Column(Float, default=0)
    avg_wait_time_seconds = Column(Integer, default=0)
    peak_viewers = Column(Integer, default=0)
    
    top_requested_tracks = Column(JSONB, default=list)
    top_requesters = Column(JSONB, default=list)
    genre_breakdown = Column(JSONB, default=dict)
    
    __table_args__ = (
        UniqueConstraint('user_id', 'date', 'hour', name='uq_user_date_hour'),
        Index('idx_analytics_user_date', 'user_id', 'date'),
    )
    
    user = relationship("User")

class Achievement(Base):
    __tablename__ = "achievements"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    code = Column(String(50), unique=True, nullable=False)
    name = Column(String(100), nullable=False)
    description = Column(Text)
    icon = Column(String(50))
    points = Column(Integer, default=10)
    category = Column(String(50))
    criteria = Column(JSONB, default=dict)
    is_secret = Column(Boolean, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class UserAchievement(Base):
    __tablename__ = "user_achievements"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False)
    achievement_id = Column(UUID(as_uuid=True), ForeignKey("achievements.id"), nullable=False)
    unlocked_at = Column(DateTime, default=datetime.utcnow)
    progress = Column(Integer, default=0)
    
    __table_args__ = (
        UniqueConstraint('user_id', 'achievement_id', name='uq_user_achievement'),
    )

class TransactionLog(Base):
    __tablename__ = "transaction_logs"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False, index=True)
    transaction_type = Column(String(20), nullable=False)
    amount_cents = Column(Integer, nullable=False)
    balance_after_cents = Column(Integer, nullable=False)
    description = Column(String(255))
    meta_data = Column(JSONB, default=dict)
    request_id = Column(UUID(as_uuid=True), ForeignKey("requests.id"))
    withdrawal_id = Column(UUID(as_uuid=True), ForeignKey("withdrawals.id"))
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    
    user = relationship("User")
    request = relationship("SongRequest")
    withdrawal = relationship("Withdrawal")

class GlobalSettings(Base):
    __tablename__ = "global_settings"
    
    key = Column(String(50), primary_key=True)
    value = Column(JSONB, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class CustomAudio(Base):
    __tablename__ = "custom_audio"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False, index=True)
    filename = Column(String(255), nullable=False)
    original_filename = Column(String(255), nullable=False)
    title = Column(String(200), nullable=False)
    artist = Column(String(200))
    duration_ms = Column(Integer, nullable=False)
    file_size = Column(Integer, nullable=False)
    file_format = Column(String(10), nullable=False)  # mp3, wav, etc.
    file_path = Column(String(500), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    
    __table_args__ = (
        Index('idx_custom_audio_user', 'user_id', 'created_at'),
    )
    
    user = relationship("User")

class PlayedSongs(Base):
    __tablename__ = "played_songs"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    user_id = Column(UUID(as_uuid=True), ForeignKey("users.id"), nullable=False, index=True)
    track_id = Column(String(255), nullable=False)  # Spotify ID, YouTube ID, or Custom Audio ID
    track_name = Column(String(200), nullable=False)
    artist_name = Column(String(200))
    duration_ms = Column(Integer)
    platform = Column(String(20), nullable=False)  # 'spotify', 'youtube', 'custom'
    platform_url = Column(String(500))  # Original URL if applicable
    played_at = Column(DateTime, default=datetime.utcnow, index=True)
    requester_name = Column(String(100))  # Who requested the song
    tip_amount = Column(Integer, default=0)  # Tip amount in cents if any
    
    __table_args__ = (
        Index('idx_played_songs_user_played', 'user_id', 'played_at'),
        Index('idx_played_songs_platform', 'platform', 'played_at'),
    )
    
    user = relationship("User")

class UserRegister(BaseModel):
    username: str = Field(..., min_length=3, max_length=50)
    email: Optional[str] = None
    password: str = Field(..., min_length=8)
    display_name: str = Field(..., min_length=1, max_length=100)
    role: str = "viewer"
    bio: Optional[str] = Field(None, max_length=500)
    twitch_username: Optional[str] = None
    youtube_username: Optional[str] = None
    tiktok_username: Optional[str] = None
    stream_url: Optional[str] = None
    referral_code: Optional[str] = None
    tos_accepted: bool = False

    @validator('username')
    def validate_username(cls, v):
        if not re.match(r'^[a-zA-Z0-9_-]+$', v):
            raise ValueError('Username can only contain letters, numbers, hyphens, and underscores')
        return v.lower()

    @validator('email')
    def validate_email_field(cls, v):
        if v:
            try:
                validate_email(v)
            except EmailNotValidError:
                raise ValueError('Invalid email address')
        return v

    @validator('password')
    def validate_password(cls, v):
        if not re.search(r'[A-Za-z]', v) or not re.search(r'[0-9]', v):
            raise ValueError('Password must contain both letters and numbers')
        return v
    
    @validator('role')
    def validate_role(cls, v):
        if v not in ['viewer', 'streamer']:
            raise ValueError('Role must be either viewer or streamer')
        return v
    
    @validator('tos_accepted')
    def validate_tos(cls, v):
        if not v:
            raise ValueError('You must accept the Terms of Service')
        return v

class UserLogin(BaseModel):
    username: str
    password: str
    remember_me: bool = False

class RequestCreate(BaseModel):
    username: str
    track_id: str
    track_name: str = Field(..., max_length=200)
    artist_name: str = Field(..., max_length=200)
    album_name: Optional[str] = Field(None, max_length=200)
    duration_ms: int = Field(..., gt=0, le=900000)
    submitter_display: str = Field(..., max_length=40)
    amount_cents: int = Field(0, ge=0)
    platform: str = "spotify"
    platform_url: Optional[str] = None
    thumbnail_url: Optional[str] = None
    preview_url: Optional[str] = None
    note: Optional[str] = Field(None, max_length=200)
    is_explicit: bool = False
    genres: List[str] = []

    @validator('submitter_display')
    def validate_submitter(cls, v):
        cleaned = re.sub(r'[\x00-\x1f\x7f-\x9f<>]', '', v.strip())
        return cleaned[:40] if cleaned else "Anonymous"
    
    @validator('platform')
    def validate_platform(cls, v):
        if v not in ['spotify', 'youtube', 'soundcloud', 'custom']:
            raise ValueError('Invalid platform')
        return v

class RequestUpdate(BaseModel):
    status: Optional[str] = None
    priority_score: Optional[float] = None
    note: Optional[str] = None

class RequestBump(BaseModel):
    amount_cents: int = Field(..., gt=0)

class RequestVoteCreate(BaseModel):
    vote_type: str = Field(..., pattern="^(up|down|skip)$")

class SettingsUpdate(BaseModel):
    accepting_requests: Optional[bool] = None
    auto_accept_verified: Optional[bool] = None
    min_tip_amount_cents: Optional[int] = Field(None, ge=0)
    max_queue_size: Optional[int] = Field(None, ge=1, le=1000)
    max_requests_per_user: Optional[int] = Field(None, ge=1, le=50)
    avg_song_seconds: Optional[int] = Field(None, ge=30, le=600)
    max_song_seconds: Optional[int] = Field(None, ge=60, le=900)
    min_song_seconds: Optional[int] = Field(None, ge=15, le=300)
    allow_explicit: Optional[bool] = None
    allow_duplicates: Optional[bool] = None
    duplicate_cooldown_minutes: Optional[int] = Field(None, ge=0, le=1440)
    viewer_can_vote_skip: Optional[bool] = None
    skip_vote_threshold: Optional[int] = Field(None, ge=1, le=100)
    request_cooldown_seconds: Optional[int] = Field(None, ge=0, le=3600)
    overlay_theme: Optional[str] = None
    overlay_settings: Optional[dict] = None
    # TODO: Re-enable after migration: hide_earnings_card: Optional[bool] = None

class ProfileUpdate(BaseModel):
    display_name: Optional[str] = Field(None, min_length=1, max_length=100)
    bio: Optional[str] = Field(None, max_length=500)
    avatar_url: Optional[str] = None
    banner_url: Optional[str] = None
    twitch_username: Optional[str] = None
    youtube_username: Optional[str] = None
    tiktok_username: Optional[str] = None
    stream_url: Optional[str] = None
    favorite_songs: Optional[str] = None
    social_links: Optional[dict] = None
    stream_schedule: Optional[dict] = None
    theme_preferences: Optional[dict] = None
    notification_preferences: Optional[dict] = None
    privacy_settings: Optional[dict] = None

class WithdrawalRequest(BaseModel):
    amount_cents: int = Field(..., ge=2500)
    platform: str = Field(..., pattern="^(paypal|cashapp|applepay|venmo|zelle|crypto)$")
    platform_identifier: str = Field(..., min_length=3, max_length=255)
    
class PlaylistCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=100)
    description: Optional[str] = Field(None, max_length=500)
    is_public: bool = False

class PlaylistTrackAdd(BaseModel):
    track_id: str
    track_name: str
    artist_name: str
    duration_ms: int
    platform: str = "spotify"
    platform_url: Optional[str] = None

class CustomAudioUpload(BaseModel):
    title: str = Field(..., min_length=1, max_length=200)
    artist: Optional[str] = Field(None, max_length=200)

class PlayedSongCreate(BaseModel):
    track_id: str = Field(..., min_length=1, max_length=255)
    track_name: str = Field(..., min_length=1, max_length=200)
    artist_name: Optional[str] = Field(None, max_length=200)
    duration_ms: Optional[int] = Field(None, ge=0)
    platform: str = Field(..., pattern="^(spotify|youtube|custom)$")
    platform_url: Optional[str] = Field(None, max_length=500)
    requester_name: Optional[str] = Field(None, max_length=100)
    tip_amount: Optional[int] = Field(0, ge=0)

class NotificationCreate(BaseModel):
    user_id: str
    title: str = Field(..., max_length=100)
    message: str = Field(..., max_length=500)
    notification_type: str = "info"
    action_url: Optional[str] = None
    icon: Optional[str] = None

class AdminLogin(BaseModel):
    password: str

class CustomAudioUpload(BaseModel):
    title: str = Field(..., min_length=1, max_length=200)
    artist: Optional[str] = Field(None, max_length=200)

class YouTubeURL(BaseModel):
    url: str

class StreamerSearchQuery(BaseModel):
    search: Optional[str] = None
    is_live: Optional[bool] = None
    is_verified: Optional[bool] = None
    genre: Optional[str] = None
    sort_by: str = "followers"
    page: int = Field(1, ge=1)
    limit: int = Field(20, ge=1, le=100)

memory_cache = {
    "users": {},
    "requests": {},
    "settings": {},
    "queue": defaultdict(list),
    "rate_limits": {},
    "sessions": {},
    "websockets": defaultdict(set),
    "playlists": {},
    "notifications": {},
    "analytics": defaultdict(dict),
    "achievements": {},
    "votes": defaultdict(dict),
}

def hash_password(password: str) -> str:
    return pwd_context.hash(password)

def verify_password(plain_password: str, hashed_password: str) -> bool:
    return pwd_context.verify(plain_password, hashed_password)

def generate_token(length: int = 32) -> str:
    return secrets.token_urlsafe(length)

def generate_referral_code(username: str) -> str:
    base = username.upper()[:6].ljust(6, 'X')
    suffix = secrets.token_urlsafe(4)[:4].upper()
    return f"{base}-{suffix}"

def create_session(user_id: str, remember: bool = False) -> str:
    session_data = {
        "user_id": user_id,
        "created": time.time(),
        "remember": remember
    }
    max_age = 86400 * 30 if remember else 86400 * 7
    return signer.dumps(session_data, salt="session")

def verify_session(session_token: str) -> Optional[str]:
    try:
        # First try with max age for remembered sessions (30 days)
        data = signer.loads(session_token, salt="session", max_age=86400*30)
        user_id = data.get("user_id")
        remember = data.get("remember", False)
        created = data.get("created", 0)
        
        # Check if non-remembered session is expired (7 days)
        if not remember and time.time() - created > 86400*7:
            return None
            
        return user_id
    except:
        return None

def create_admin_session() -> str:
    session_data = {
        "is_admin": True,
        "created": time.time(),
        "csrf_token": generate_token(16)
    }
    return signer.dumps(session_data, salt="admin")

def verify_admin_session(session_token: str) -> tuple[bool, Optional[str]]:
    try:
        data = signer.loads(session_token, salt="admin", max_age=86400*7)
        return data.get("is_admin", False), data.get("csrf_token")
    except:
        return False, None

twitch_token_cache = {"token": None, "expires": 0}

async def get_twitch_token():
    if twitch_token_cache["token"] and time.time() < twitch_token_cache["expires"]:
        return twitch_token_cache["token"]
    
    async with httpx.AsyncClient() as client:
        response = await client.post(
            "https://id.twitch.tv/oauth2/token",
            data={
                "client_id": TWITCH_CLIENT_ID,
                "client_secret": TWITCH_CLIENT_SECRET,
                "grant_type": "client_credentials"
            }
        )
        if response.status_code == 200:
            data = response.json()
            twitch_token_cache["token"] = data["access_token"]
            twitch_token_cache["expires"] = time.time() + data["expires_in"] - 60
            return twitch_token_cache["token"]
    return None

async def check_twitch_live_status(username: str) -> dict:
    if not username or not TWITCH_CLIENT_ID:
        return {"is_live": False}
    
    try:
        token = await get_twitch_token()
        if not token:
            return {"is_live": False}
            
        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"https://api.twitch.tv/helix/streams?user_login={username}",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Client-Id": TWITCH_CLIENT_ID
                }
            )
            if response.status_code == 200:
                data = response.json()
                if data.get("data"):
                    stream = data["data"][0]
                    return {
                        "is_live": True,
                        "viewer_count": stream.get("viewer_count", 0),
                        "game_name": stream.get("game_name", ""),
                        "title": stream.get("title", ""),
                        "thumbnail_url": stream.get("thumbnail_url", "").replace("{width}", "640").replace("{height}", "360"),
                        "started_at": stream.get("started_at", "")
                    }
    except Exception as e:
        logger.error(f"Twitch API error for {username}: {e}")
    
    return {"is_live": False}

spotify_token_cache = {"token": None, "expires": 0}

async def get_spotify_token():
    if spotify_token_cache["token"] and time.time() < spotify_token_cache["expires"]:
        return spotify_token_cache["token"]
    
    if (not SPOTIFY_CLIENT_ID or not SPOTIFY_CLIENT_SECRET or 
        SPOTIFY_CLIENT_ID == "YOUR_SPOTIFY_CLIENT_ID" or 
        SPOTIFY_CLIENT_SECRET == "YOUR_SPOTIFY_CLIENT_SECRET"):
        return None
        
    async with httpx.AsyncClient() as client:
        response = await client.post(
            "https://accounts.spotify.com/api/token",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data={
                "grant_type": "client_credentials",
                "client_id": SPOTIFY_CLIENT_ID,
                "client_secret": SPOTIFY_CLIENT_SECRET,
            }
        )
        if response.status_code == 200:
            data = response.json()
            spotify_token_cache["token"] = data["access_token"]
            spotify_token_cache["expires"] = time.time() + data["expires_in"] - 60
            return spotify_token_cache["token"]
    return None

async def get_youtube_video_info(video_id: str) -> Optional[dict]:
    if not YOUTUBE_API_KEY:
        return None
        
    async with httpx.AsyncClient() as client:
        response = await client.get(
            "https://www.googleapis.com/youtube/v3/videos",
            params={
                "part": "snippet,contentDetails",
                "id": video_id,
                "key": YOUTUBE_API_KEY
            }
        )
        if response.status_code == 200:
            data = response.json()
            if data.get("items"):
                item = data["items"][0]
                snippet = item["snippet"]
                duration = item["contentDetails"]["duration"]
                
                match = re.match(r'PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?', duration)
                if match:
                    hours = int(match.group(1) or 0)
                    minutes = int(match.group(2) or 0)
                    seconds = int(match.group(3) or 0)
                    duration_ms = (hours * 3600 + minutes * 60 + seconds) * 1000
                else:
                    duration_ms = 180000
                
                return {
                    "track_id": video_id,
                    "track_name": snippet["title"],
                    "artist_name": snippet["channelTitle"],
                    "duration_ms": duration_ms,
                    "thumbnail_url": snippet["thumbnails"]["high"]["url"],
                    "platform": "youtube",
                    "platform_url": f"https://youtube.com/watch?v={video_id}"
                }
    return None

def extract_youtube_id(url: str) -> Optional[str]:
    patterns = [
        r'(?:https?://)?(?:www\.)?youtube\.com/watch\?v=([a-zA-Z0-9_-]{11})',
        r'(?:https?://)?(?:www\.)?youtu\.be/([a-zA-Z0-9_-]{11})',
        r'(?:https?://)?(?:www\.)?youtube\.com/embed/([a-zA-Z0-9_-]{11})',
    ]
    for pattern in patterns:
        match = re.search(pattern, url)
        if match:
            return match.group(1)
    return None

class QueueManager:
    def __init__(self):
        self.redis = redis_client if REDIS_AVAILABLE else None
    
    async def add_request(self, streamer_id: str, request_id: str, priority: float):
        key = f"queue:{streamer_id}"
        if self.redis:
            await self.redis.zadd(key, {request_id: -priority})
            await self.redis.expire(key, 86400)
        else:
            memory_cache["queue"][streamer_id].append((request_id, priority))
            memory_cache["queue"][streamer_id].sort(key=lambda x: x[1], reverse=True)
    
    async def update_priority(self, streamer_id: str, request_id: str, priority: float):
        await self.add_request(streamer_id, request_id, priority)
    
    async def list_requests(self, streamer_id: str, limit: int = -1) -> List[str]:
        key = f"queue:{streamer_id}"
        if self.redis:
            return await self.redis.zrange(key, 0, limit - 1 if limit > 0 else -1)
        else:
            queue = memory_cache["queue"].get(streamer_id, [])
            ids = [req_id for req_id, _ in queue]
            return ids[:limit] if limit > 0 else ids
    
    async def remove_request(self, streamer_id: str, request_id: str):
        key = f"queue:{streamer_id}"
        if self.redis:
            await self.redis.zrem(key, request_id)
        else:
            if streamer_id in memory_cache["queue"]:
                memory_cache["queue"][streamer_id] = [
                    (rid, p) for rid, p in memory_cache["queue"][streamer_id] 
                    if rid != request_id
                ]
    
    async def get_position(self, streamer_id: str, request_id: str) -> Optional[int]:
        key = f"queue:{streamer_id}"
        if self.redis:
            rank = await self.redis.zrank(key, request_id)
            return rank + 1 if rank is not None else None
        else:
            queue = memory_cache["queue"].get(streamer_id, [])
            for i, (rid, _) in enumerate(queue):
                if rid == request_id:
                    return i + 1
            return None
    
    async def clear_queue(self, streamer_id: str):
        key = f"queue:{streamer_id}"
        if self.redis:
            await self.redis.delete(key)
        else:
            memory_cache["queue"][streamer_id] = []

queue_manager = QueueManager()

class RateLimiter:
    def __init__(self):
        self.redis = redis_client if REDIS_AVAILABLE else None
    
    async def check_rate_limit(self, key: str, limit: int, window: int) -> tuple[bool, int]:
        if self.redis:
            current = await self.redis.incr(key)
            if current == 1:
                await self.redis.expire(key, window)
            remaining = max(0, limit - current)
            return current <= limit, remaining
        else:
            now = time.time()
            if key in memory_cache["rate_limits"]:
                data = memory_cache["rate_limits"][key]
                if now < data["reset_time"]:
                    data["count"] += 1
                    remaining = max(0, limit - data["count"])
                    return data["count"] <= limit, remaining
                else:
                    memory_cache["rate_limits"][key] = {
                        "count": 1,
                        "reset_time": now + window
                    }
                    return True, limit - 1
            else:
                memory_cache["rate_limits"][key] = {
                    "count": 1,
                    "reset_time": now + window
                }
                return True, limit - 1

rate_limiter = RateLimiter()

async def get_db():
    if DB_AVAILABLE:
        async with AsyncSessionLocal() as session:
            yield session
    else:
        yield None

async def init_db():
    if not DB_AVAILABLE:
        return

    async with engine.connect() as conn:
        # Use a PostgreSQL advisory lock to ensure only one worker runs migrations
        async with conn.begin():
            # The lock number (e.g., 12345) is arbitrary but should be unique
            result = await conn.execute(text("SELECT pg_try_advisory_xact_lock(12345)"))
            got_lock = result.scalar()

            if not got_lock:
                logger.info("Another instance is handling migrations. Skipping.")
                return

            logger.info("Acquired migration lock. Running schema checks...")

            # Run standard schema creation
            await conn.run_sync(Base.metadata.create_all, checkfirst=True)

            # Handle manual migrations within the same locked transaction
            migrations = [
                "CREATE INDEX IF NOT EXISTS idx_user_username_lower ON users (LOWER(username));",
                "CREATE INDEX IF NOT EXISTS idx_request_created_at_desc ON requests (created_at DESC);",
                "CREATE INDEX IF NOT EXISTS idx_notification_user_unread ON notifications (user_id, is_read) WHERE is_read = false;",
                "CREATE INDEX IF NOT EXISTS idx_played_songs_duplicate_check ON played_songs (user_id, track_id, platform, played_at DESC);",
                "ALTER TABLE users ALTER COLUMN avatar_url TYPE TEXT;",
                "ALTER TABLE users ALTER COLUMN banner_url TYPE TEXT;",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS spotify_access_token TEXT;",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS spotify_refresh_token TEXT;",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS spotify_token_expires_at TIMESTAMP;",
            ]

            for migration in migrations:
                try:
                    await conn.execute(text(migration))
                except Exception as e:
                    logger.warning(f"Could not apply migration: {migration}. Reason: {e}")

            logger.info("Migrations complete. Releasing lock.")

async def get_current_user(request: Request, db: AsyncSession = Depends(get_db)) -> Optional[Dict]:
    session_token = request.cookies.get("session_id")
    if not session_token:
        auth_header = request.headers.get("Authorization")
        if auth_header and auth_header.startswith("Bearer "):
            session_token = auth_header[7:]
    
    if not session_token:
        logger.debug("No session token found in cookies or Authorization header")
        return None
    
    user_id = verify_session(session_token)
    if not user_id:
        logger.debug("Session token verification failed - token may be expired or invalid")
        return None
    
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(User).where(User.id == user_id).options(
                selectinload(User.streamer_settings)
            )
        )
        user = result.scalar_one_or_none()
        if user:
            # user.last_seen = datetime.utcnow()
            # await db.commit() 
            
            # FIX: Added total_earned_cents and lifetime_requests_received to the returned data
            return {
                "id": str(user.id),
                "username": user.username,
                "email": user.email,
                "display_name": user.display_name,
                "role": user.role,
                "avatar_url": user.avatar_url,
                "is_verified": user.is_verified,
                "is_partner": user.is_partner,
                "balance_cents": user.balance_cents,
                "total_earned_cents": user.total_earned_cents,
                "lifetime_requests_received": user.lifetime_requests_received,
                "viewer_level": user.viewer_level,
                "viewer_xp": user.viewer_xp,
                "achievements": user.achievements,
                "badges": user.badges,
                "notification_preferences": user.notification_preferences,
                "theme_preferences": user.theme_preferences,
                "two_factor_enabled": user.two_factor_enabled,
                "referral_code": user.referral_code,
                "spotify_connected": bool(user.spotify_refresh_token),
                "spotify_access_token": user.spotify_access_token,
                "streamer_settings": {
                    "accepting_requests": user.streamer_settings.accepting_requests,
                    "max_queue_size": user.streamer_settings.max_queue_size,
                    "overlay_theme": user.streamer_settings.overlay_theme,
                    # TODO: Re-enable after migration: "hide_earnings_card": user.streamer_settings.hide_earnings_card,
                } if user.streamer_settings else None
            }
    else:
        return memory_cache["users"].get(user_id)
    
    return None

async def require_user(user: Optional[Dict] = Depends(get_current_user)) -> Dict:
    if not user:
        logger.warning("Authentication failed: No user found in session")
        raise HTTPException(status_code=401, detail="Authentication required - please refresh the page and try again")
    logger.debug(f"User authenticated: {user.get('id')} with role {user.get('role')}")
    return user

async def require_streamer(user: Dict = Depends(require_user)) -> Dict:
    if user.get("role") != "streamer":
        logger.warning(f"Authorization failed: User {user.get('id')} has role '{user.get('role')}' but streamer required")
        raise HTTPException(status_code=403, detail="Streamer access required - only streamers can request withdrawals")
    return user

async def get_admin_user(request: Request) -> bool:
    session_token = request.cookies.get("admin_session")
    if not session_token:
        return False
    is_admin, _ = verify_admin_session(session_token)
    return is_admin

async def check_admin_attempts(ip: str, db: AsyncSession = None) -> bool:
    now = datetime.utcnow()
    
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(AdminAttempts).where(AdminAttempts.ip_address == ip)
        )
        attempt = result.scalar_one_or_none()
        
        if attempt:
            if attempt.locked_until and now < attempt.locked_until:
                return False
            if attempt.failed_attempts >= 5:
                attempt.locked_until = now + timedelta(hours=1)
                await db.commit()
                return False
    return True

async def log_admin_attempt(
    ip: str,
    action: str,
    success: bool,
    user_agent: str = None,
    details: dict = None,
    db: AsyncSession = None
):
    if DB_AVAILABLE and db:
        log = AdminLog(
            ip_address=ip,
            user_agent=user_agent,
            action=action,
            details=details or {},
            success=success
        )
        db.add(log)
        
        if action == "login":
            result = await db.execute(
                select(AdminAttempts).where(AdminAttempts.ip_address == ip)
            )
            attempt = result.scalar_one_or_none()
            
            if not attempt:
                attempt = AdminAttempts(ip_address=ip)
                db.add(attempt)
            
            if success:
                attempt.failed_attempts = 0
                attempt.locked_until = None
            else:
                attempt.failed_attempts = (attempt.failed_attempts or 0) + 1
                attempt.last_attempt = datetime.utcnow()
        
        await db.commit()

def calculate_priority(
    is_paid: bool,
    amount_cents: int,
    created_at: datetime,
    submitter_type: str = "viewer",
    vote_score: int = 0
) -> float:
    base = 1000 if is_paid else 100
    
    type_multipliers = {
        "moderator": 2.0,
        "subscriber": 1.5,
        "follower": 1.2,
        "viewer": 1.0
    }
    type_mult = type_multipliers.get(submitter_type, 1.0)
    
    age_minutes = (datetime.utcnow() - created_at).total_seconds() / 60
    age_component = min(age_minutes * 2, 300)
    
    money_component = amount_cents * 0.5 if is_paid else 0
    vote_component = vote_score * 10
    
    return (base * type_mult) + age_component + money_component + vote_component

async def calculate_queue_eta(
    streamer_id: str,
    request_id: str,
    avg_song_seconds: int = 210,
    db: AsyncSession = None
) -> int:
    queue_ids = await queue_manager.list_requests(streamer_id)
    position = await queue_manager.get_position(streamer_id, request_id)
    
    if not position:
        return 0
    
    eta_seconds = 0
    for i, qid in enumerate(queue_ids):
        if i >= position - 1:
            break
        
        if DB_AVAILABLE and db:
            result = await db.execute(
                select(SongRequest.duration_ms).where(SongRequest.id == qid)
            )
            duration = result.scalar()
            eta_seconds += (duration // 1000) if duration else avg_song_seconds
        else:
            req = memory_cache["requests"].get(qid)
            if req:
                eta_seconds += req.get("duration_ms", avg_song_seconds * 1000) // 1000
            else:
                eta_seconds += avg_song_seconds
    
    return eta_seconds

async def broadcast_to_streamer(streamer_id: str, message: dict):
    websockets = memory_cache["websockets"].get(f"streamer:{streamer_id}", set())
    disconnected = set()
    
    for ws in list(websockets):
        try:
            await ws.send_json(message)
        except:
            disconnected.add(ws)
    
    for ws in disconnected:
        websockets.discard(ws)

async def broadcast_to_viewers(streamer_username: str, message: dict):
    websockets = memory_cache["websockets"].get(f"viewer:{streamer_username}", set())
    disconnected = set()
    
    for ws in list(websockets):
        try:
            await ws.send_json(message)
        except:
            disconnected.add(ws)
    
    for ws in disconnected:
        websockets.discard(ws)

async def create_notification(
    user_id: str,
    title: str,
    message: str,
    notification_type: str = "info",
    action_url: Optional[str] = None,
    icon: Optional[str] = None,
    db: AsyncSession = None
):
    if DB_AVAILABLE and db:
        notification = Notification(
            user_id=user_id,
            title=title,
            message=message,
            notification_type=notification_type,
            action_url=action_url,
            icon=icon
        )
        db.add(notification)
        # FIX: Removed `await db.commit()` to allow the calling function to manage the transaction.
        
        websockets = memory_cache["websockets"].get(f"user:{user_id}", set())
        for ws in list(websockets):
            try:
                await ws.send_json({
                    "type": "notification",
                    "notification": {
                        "id": str(notification.id),
                        "title": title,
                        "message": message,
                        "type": notification_type,
                        "icon": icon,
                        "created_at": notification.created_at.isoformat() if notification.created_at else datetime.utcnow().isoformat()
                    }
                })
            except:
                pass

async def check_achievements(user_id: str, context: str, db: AsyncSession):
    pass

async def cleanup_abandoned_payments(db: AsyncSession):
    """Clean up payment requests that were abandoned (older than 30 minutes)"""
    if not DB_AVAILABLE or not db:
        return
    
    cutoff_time = datetime.utcnow() - timedelta(minutes=30)
    
    # Find abandoned payment requests
    result = await db.execute(
        select(SongRequest).where(
            and_(
                SongRequest.status == "pending_payment",
                SongRequest.created_at < cutoff_time
            )
        )
    )
    abandoned_requests = result.scalars().all()
    
    for req in abandoned_requests:
        # Delete associated payment records
        await db.execute(
            delete(Payment).where(Payment.request_id == req.id)
        )
        
        # Delete the request
        await db.delete(req)
        
        logger.info(f"Cleaned up abandoned payment request {req.id} for {req.track_name}")
    
    if abandoned_requests:
        await db.commit()
        logger.info(f"Cleaned up {len(abandoned_requests)} abandoned payment requests")

async def update_analytics(
    user_id: str,
    metric: str,
    value: int = 1,
    metadata: dict = None,
    db: AsyncSession = None
):
    if DB_AVAILABLE and db:
        now = datetime.utcnow()
        hour = now.hour
        date = now.replace(hour=0, minute=0, second=0, microsecond=0)
        
        result = await db.execute(
            select(StreamerAnalytics).where(
                and_(
                    StreamerAnalytics.user_id == user_id,
                    StreamerAnalytics.date == date,
                    StreamerAnalytics.hour == hour
                )
            )
        )
        analytics = result.scalar_one_or_none()
        
        if not analytics:
            analytics = StreamerAnalytics(
                user_id=user_id,
                date=date,
                hour=hour,
                total_requests=0,
                paid_requests=0,
                free_requests=0,
                skipped_requests=0,
                revenue_cents=0,
                new_followers=0,
                peak_viewers=0
            )
            db.add(analytics)
        
        # FIX: Coalesce None to 0 before incrementing
        if metric == "request":
            analytics.total_requests = (analytics.total_requests or 0) + 1
            if metadata and metadata.get("is_paid"):
                analytics.paid_requests = (analytics.paid_requests or 0) + 1
                analytics.revenue_cents = (analytics.revenue_cents or 0) + metadata.get("amount", 0)
            else:
                analytics.free_requests = (analytics.free_requests or 0) + 1
        elif metric == "skip":
            analytics.skipped_requests = (analytics.skipped_requests or 0) + 1
        elif metric == "follower":
            analytics.new_followers = (analytics.new_followers or 0) + value
        elif metric == "viewer":
            analytics.peak_viewers = max(analytics.peak_viewers or 0, value)
        
        # Don't commit here - let the calling function manage the transaction
        # await db.commit()

app = FastAPI(
    title="streambeatz API",
    version="2.0.0",
    description="Advanced song request platform for streamers"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount static files
app.mount("/static", StaticFiles(directory="static"), name="static")

# Debug middleware for withdrawal requests
@app.middleware("http")
async def debug_withdrawal_middleware(request: Request, call_next):
    if request.url.path == "/api/withdraw":
        logger.info(f"Withdrawal request details:")
        logger.info(f"  Method: {request.method}")
        logger.info(f"  Headers: {dict(request.headers)}")
        logger.info(f"  Cookies: {dict(request.cookies)}")
        
        # Log request body
        if request.method == "POST":
            body = await request.body()
            if body:
                logger.info(f"  Body: {body.decode('utf-8', errors='ignore')}")
            else:
                logger.info("  Body: Empty")
    
    response = await call_next(request)
    
    if request.url.path == "/api/withdraw":
        logger.info(f"Withdrawal response: {response.status_code}")
    
    return response

@app.on_event("startup")
async def startup():
    await init_db()
    logger.info("streambeatz server started")
    
    # Schedule periodic cleanup of abandoned payments
    if DB_AVAILABLE:
        async def periodic_cleanup():
            while True:
                try:
                    async with AsyncSessionLocal() as db:
                        await cleanup_abandoned_payments(db)
                except Exception as e:
                    logger.error(f"Error in periodic cleanup: {e}")
                await asyncio.sleep(300)  # Run every 5 minutes
        
        # Start the cleanup task in the background
        asyncio.create_task(periodic_cleanup())

@app.on_event("shutdown")
async def shutdown():
    for ws_set in memory_cache["websockets"].values():
        for ws in list(ws_set):
            try:
                await ws.close()
            except:
                pass
    logger.info("streambeatz server stopped")

@app.get("/favicon.ico", include_in_schema=False)
async def favicon():
    return FileResponse("favicon.ico")

@app.get("/demo.mp4", include_in_schema=False)
async def demo_video():
    return FileResponse("DEMO.mp4", media_type="video/mp4")

@app.get("/", response_class=HTMLResponse)
async def root(request: Request, db: AsyncSession = Depends(get_db)):
    # Check if user is already logged in and redirect to dashboard
    current_user = await get_current_user(request, db)
    if current_user:
        if current_user.get('role') == 'streamer':
            return RedirectResponse(url="/streamer/dashboard", status_code=302)
        else:
            return RedirectResponse(url="/viewer/dashboard", status_code=302)
    
    live_streamers = []
    featured_streamers = []
    
    if DB_AVAILABLE and db:
        live_result = await db.execute(
            select(User).where(
                and_(User.role == "streamer", User.is_live == True)
            ).order_by(User.is_partner.desc(), func.random()).limit(12)
        )
        live_users = live_result.scalars().all()
        
        featured_result = await db.execute(
            select(User).where(
                and_(User.role == "streamer", User.is_verified == True)
            ).order_by(func.random()).limit(8)
        )
        featured_users = featured_result.scalars().all()
        
        for streamer in live_users:
            follower_count = await db.scalar(
                select(func.count(UserFollow.id)).where(UserFollow.following_id == streamer.id)
            )
            
            twitch_data = await check_twitch_live_status(streamer.twitch_username) if streamer.twitch_username else {"is_live": False}
            
            live_streamers.append({
                "username": streamer.username,
                "display_name": streamer.display_name,
                "bio": streamer.bio or "Music lover streaming live!",
                "avatar_url": streamer.avatar_url or f"https://api.dicebear.com/7.x/avataaars/svg?seed={streamer.username}",
                "is_verified": streamer.is_verified,
                "is_partner": streamer.is_partner,
                "viewer_count": twitch_data.get("viewer_count", 0),
                "stream_title": twitch_data.get("title", "Live Stream"),
                "game_name": twitch_data.get("game_name", "Music"),
                "thumbnail_url": twitch_data.get("thumbnail_url"),
                "follower_count": follower_count,
                "badges": streamer.badges or []
            })
        
        for streamer in featured_users:
            if not any(s["username"] == streamer.username for s in live_streamers):
                follower_count = await db.scalar(
                    select(func.count(UserFollow.id)).where(UserFollow.following_id == streamer.id)
                )
                
                featured_streamers.append({
                    "username": streamer.username,
                    "display_name": streamer.display_name,
                    "bio": streamer.bio or "Quality music streams",
                    "avatar_url": streamer.avatar_url or f"https://api.dicebear.com/7.x/avataaars/svg?seed={streamer.username}",
                    "is_verified": streamer.is_verified,
                    "is_partner": streamer.is_partner,
                    "follower_count": follower_count,
                    "badges": streamer.badges or []
                })
    
    live_streamers.sort(key=lambda x: (not x["is_partner"], -x["viewer_count"]))
    
    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>streambeatz - Interactive Music Requests for Live Streams</title>
    <link rel="icon" type="image/x-icon" href="/favicon.ico">
    <meta name="description" content="The ultimate song request platform for streamers. Real-time queue management, Spotify & YouTube integration, viewer engagement tools, and seamless monetization.">
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800;900&display=swap');
        
        * {{
            font-family: 'Inter', sans-serif;
        }}
        
        body {{
            background: #0a0a0a;
            color: #ffffff;
            overflow-x: hidden;
        }}
        
        @keyframes gradient {{
            0% {{ background-position: 0% 50%; }}
            50% {{ background-position: 100% 50%; }}
            100% {{ background-position: 0% 50%; }}
        }}
        
        .animated-gradient {{
            background: linear-gradient(-45deg, #ee7752, #e73c7e, #23a6d5, #23d5ab);
            background-size: 400% 400%;
            animation: gradient 15s ease infinite;
        }}
        
        .glass {{
            background: rgba(255, 255, 255, 0.05);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1);
        }}
        
        .neon-glow {{
            box-shadow: 0 0 20px rgba(99, 102, 241, 0.5);
        }}
        
        .hover-lift {{
            transition: all 0.3s ease;
        }}
        
        .hover-lift:hover {{
            transform: translateY(-5px);
            box-shadow: 0 10px 40px rgba(99, 102, 241, 0.3);
        }}
        
        @keyframes float {{
            0%, 100% {{ transform: translateY(0px); }}
            50% {{ transform: translateY(-20px); }}
        }}
        
        .float-animation {{
            animation: float 6s ease-in-out infinite;
        }}
        
        @keyframes pulse {{
            0%, 100% {{ opacity: 1; }}
            50% {{ opacity: 0.5; }}
        }}
        
        .pulse-animation {{
            animation: pulse 2s ease-in-out infinite;
        }}
        
        .streamer-card {{
            position: relative;
            overflow: hidden;
        }}
        
        .streamer-card::before {{
            content: '';
            position: absolute;
            top: -2px;
            left: -2px;
            right: -2px;
            bottom: -2px;
            background: linear-gradient(45deg, #f093fb, #f5576c, #4facfe, #00f2fe);
            border-radius: 12px;
            opacity: 0;
            transition: opacity 0.3s ease;
            z-index: -1;
        }}
        
        .streamer-card:hover::before {{
            opacity: 1;
        }}
        
        .badge {{
            display: inline-flex;
            align-items: center;
            padding: 2px 8px;
            border-radius: 9999px;
            font-size: 0.75rem;
            font-weight: 600;
        }}
        
        .badge-partner {{
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
        }}
        
        .badge-verified {{
            background: #10b981;
            color: white;
        }}
        
        .live-indicator {{
            position: relative;
            display: inline-flex;
            align-items: center;
        }}
        
        .live-indicator::before {{
            content: '';
            position: absolute;
            width: 8px;
            height: 8px;
            background: #ef4444;
            border-radius: 50%;
            animation: pulse 2s ease-in-out infinite;
        }}
        
        .section-divider {{
            background: linear-gradient(90deg, transparent, rgba(99, 102, 241, 0.5), transparent);
            height: 1px;
            width: 100%;
            margin: 4rem 0;
        }}
        
        .feature-grid {{
            display: grid;
            gap: 2rem;
            grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
        }}
        
        .stat-card {{
            background: linear-gradient(135deg, rgba(99, 102, 241, 0.1), rgba(139, 92, 246, 0.1));
            border: 1px solid rgba(99, 102, 241, 0.2);
            padding: 2rem;
            border-radius: 1rem;
            text-align: center;
        }}
        
        .cta-button {{
            position: relative;
            overflow: hidden;
            transition: all 0.3s ease;
        }}
        
        .cta-button::before {{
            content: '';
            position: absolute;
            top: 0;
            left: -100%;
            width: 100%;
            height: 100%;
            background: linear-gradient(90deg, transparent, rgba(255, 255, 255, 0.2), transparent);
            transition: left 0.5s ease;
        }}
        
        .cta-button:hover::before {{
            left: 100%;
        }}
        
        ::-webkit-scrollbar {{
            width: 10px;
        }}
        
        ::-webkit-scrollbar-track {{
            background: #1a1a1a;
        }}
        
        ::-webkit-scrollbar-thumb {{
            background: #4c1d95;
            border-radius: 5px;
        }}
        
        ::-webkit-scrollbar-thumb:hover {{
            background: #5b21b6;
        }}
    </style>
</head>
<body>
    <nav class="fixed top-0 w-full z-50 glass">
        <div class="container mx-auto px-4 sm:px-6 py-4">
            <div class="flex items-center justify-between">
                <a href="/" class="flex items-center space-x-2 sm:space-x-3">
                    <div class="w-8 h-8 sm:w-10 sm:h-10 animated-gradient rounded-lg flex items-center justify-center">
                        <i class="fas fa-music text-white text-sm sm:text-base"></i>
                    </div>
                    <span class="text-lg sm:text-2xl font-bold bg-gradient-to-r from-purple-400 to-pink-400 bg-clip-text text-transparent">
                        streambeatz
                    </span>
                </a>
                
                <!-- Desktop Navigation -->
                <div class="hidden md:flex items-center space-x-8">
                    <a href="#features" class="hover:text-purple-400 transition">Features</a>
                    <a href="#live" class="hover:text-purple-400 transition">Live Now</a>
                    <a href="#pricing" class="hover:text-purple-400 transition">Pricing</a>
                    <a href="/api-docs" class="hover:text-purple-400 transition">API</a>
                </div>
                
                <!-- Desktop Auth Buttons -->
                <div class="hidden md:flex items-center space-x-4">
                    <a href="/login" class="hover:text-purple-400 transition">Login</a>
                    <a href="/register" class="px-6 py-2 animated-gradient rounded-full text-white font-semibold hover-lift">
                        Get Started
                    </a>
                </div>
                
                <!-- Mobile Hamburger Menu -->
                <button class="md:hidden p-2 rounded-lg hover:bg-white/10 transition" onclick="document.getElementById('sidebar').classList.toggle('open'); document.getElementById('mobileBackdrop').classList.toggle('active');">
                    <i class="fas fa-bars text-xl"></i>
                </button>
            </div>
            
            <!-- Mobile Navigation Menu -->
            <div id="mobileMenu" class="hidden md:hidden mt-4 py-4 border-t border-gray-700">
                <div class="flex flex-col space-y-4">
                    <a href="#features" class="block py-2 px-4 hover:text-purple-400 hover:bg-white/5 rounded-lg transition" onclick="document.getElementById('sidebar').classList.toggle('open'); document.getElementById('mobileBackdrop').classList.toggle('active');">Features</a>
                    <a href="#live" class="block py-2 px-4 hover:text-purple-400 hover:bg-white/5 rounded-lg transition" onclick="document.getElementById('sidebar').classList.toggle('open'); document.getElementById('mobileBackdrop').classList.toggle('active');">Live Now</a>
                    <a href="#pricing" class="block py-2 px-4 hover:text-purple-400 hover:bg-white/5 rounded-lg transition" onclick="document.getElementById('sidebar').classList.toggle('open'); document.getElementById('mobileBackdrop').classList.toggle('active');">Pricing</a>
                    <a href="/api-docs" class="block py-2 px-4 hover:text-purple-400 hover:bg-white/5 rounded-lg transition" onclick="document.getElementById('sidebar').classList.toggle('open'); document.getElementById('mobileBackdrop').classList.toggle('active');">API</a>
                    <div class="border-t border-gray-700 pt-4 mt-4">
                        <a href="/login" class="block py-2 px-4 hover:text-purple-400 hover:bg-white/5 rounded-lg transition mb-2">Login</a>
                        <a href="/register" class="block py-2 px-4 bg-purple-600 hover:bg-purple-700 rounded-lg transition text-center font-semibold">Get Started</a>
                    </div>
                </div>
            </div>
        </div>
    </nav>
    
    <section class="min-h-screen flex items-center justify-center relative pt-20">
        <div class="absolute inset-0 overflow-hidden">
            <div class="absolute top-20 left-20 w-72 h-72 bg-purple-500 rounded-full mix-blend-multiply filter blur-3xl opacity-20 float-animation"></div>
            <div class="absolute top-40 right-20 w-96 h-96 bg-pink-500 rounded-full mix-blend-multiply filter blur-3xl opacity-20 float-animation" style="animation-delay: 2s;"></div>
            <div class="absolute bottom-20 left-1/2 w-80 h-80 bg-blue-500 rounded-full mix-blend-multiply filter blur-3xl opacity-20 float-animation" style="animation-delay: 4s;"></div>
        </div>
        
        <div class="container mx-auto px-4 sm:px-6 text-center relative z-10">
            <div class="mb-6 sm:mb-8 float-animation">
                <span class="px-3 sm:px-4 py-2 glass rounded-full text-xs sm:text-sm font-medium">
                    <i class="fas fa-fire text-orange-500 mr-2"></i>
                    Join our growing streamer community
                </span>
            </div>
            
            <h1 class="text-3xl sm:text-5xl md:text-7xl font-black mb-6 leading-tight">
                Transform Your Stream<br/>
                <span class="bg-gradient-to-r from-purple-400 via-pink-400 to-blue-400 bg-clip-text text-transparent">
                    With Interactive Music
                </span>
            </h1>
            
            <p class="text-lg sm:text-xl md:text-2xl text-gray-300 mb-8 sm:mb-10 max-w-3xl mx-auto px-4">
                Let viewers request songs in real-time. Manage queues effortlessly. 
                Monetize with tips. All while keeping your stream engaging and interactive.
            </p>
            
            <div class="flex flex-col sm:flex-row gap-4 justify-center items-center mb-8 sm:mb-12 px-4">
                <a href="/register?role=streamer" class="group w-full sm:w-auto px-6 sm:px-8 py-3 sm:py-4 animated-gradient rounded-full text-white font-semibold text-base sm:text-lg hover-lift cta-button text-center">
                    Start Streaming
                    <i class="fas fa-arrow-right ml-2 group-hover:translate-x-1 transition-transform"></i>
                </a>
                <button onclick="openDemoModal()" class="w-full sm:w-auto px-6 sm:px-8 py-3 sm:py-4 glass rounded-full text-white font-semibold text-base sm:text-lg hover:bg-white/10 transition text-center">
                    <i class="fas fa-play mr-2"></i>
                    Watch Demo
                </button>
            </div>
            
            <div class="grid grid-cols-2 md:grid-cols-4 gap-4 sm:gap-6 md:gap-8 max-w-4xl mx-auto">
                <div class="stat-card hover-lift">
                    <div class="text-2xl sm:text-3xl font-bold text-purple-400">500K+</div>
                    <div class="text-gray-400 text-sm sm:text-base">Songs Requested</div>
                </div>
                <div class="stat-card hover-lift">
                    <div class="text-2xl sm:text-3xl font-bold text-pink-400">$50K+</div>
                    <div class="text-gray-400 text-sm sm:text-base">Tips Processed</div>
                </div>
                <div class="stat-card hover-lift">
                    <div class="text-2xl sm:text-3xl font-bold text-blue-400">99.9%</div>
                    <div class="text-gray-400 text-sm sm:text-base">Uptime</div>
                </div>
                <div class="stat-card hover-lift">
                    <div class="text-2xl sm:text-3xl font-bold text-green-400">24/7</div>
                    <div class="text-gray-400 text-sm sm:text-base">Support</div>
                </div>
            </div>
        </div>
    </section>
    
    <div class="section-divider"></div>
    
    <section id="live" class="py-20">
        <div class="container mx-auto px-6">
            <div class="text-center mb-12">
                <h2 class="text-4xl md:text-5xl font-bold mb-4">
                    <span class="live-indicator mr-3">
                        <span class="ml-3">Live Now</span>
                    </span>
                </h2>
                <p class="text-xl text-gray-400">Jump into active streams and request your favorite songs</p>
            </div>
            
            <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 gap-6">
                {''.join([f'''
                <div class="streamer-card glass rounded-xl p-6 hover-lift">
                    <div class="flex items-start justify-between mb-4">
                        <div class="flex items-center space-x-3">
                            <img src="{streamer['avatar_url']}" alt="{streamer['display_name']}" 
                                 class="w-12 h-12 rounded-full ring-2 ring-purple-500">
                            <div>
                                <h3 class="font-semibold flex items-center gap-2">
                                    {streamer['display_name']}
                                    {f'<span class="badge badge-partner"><i class="fas fa-crown mr-1"></i>Partner</span>' if streamer['is_partner'] else ''}
                                    {f'<span class="badge badge-verified"><i class="fas fa-check"></i></span>' if streamer['is_verified'] and not streamer['is_partner'] else ''}
                                </h3>
                                <p class="text-sm text-gray-400">@{streamer['username']}</p>
                            </div>
                        </div>
                        <div class="flex items-center text-red-500">
                            <div class="w-2 h-2 bg-red-500 rounded-full mr-1 pulse-animation"></div>
                            <span class="text-sm font-medium">{streamer['viewer_count']}</span>
                        </div>
                    </div>
                    
                    <div class="mb-4">
                        {f'<img src="{streamer["thumbnail_url"]}" alt="Stream thumbnail" class="w-full h-32 object-cover rounded-lg mb-3">' if streamer.get('thumbnail_url') else '<div class="w-full h-32 animated-gradient rounded-lg mb-3"></div>'}
                        <p class="text-sm text-gray-300 line-clamp-2">{streamer['stream_title']}</p>
                        <p class="text-xs text-gray-500 mt-1">{streamer['game_name']}</p>
                    </div>
                    
                    <div class="flex items-center justify-between text-sm text-gray-400 mb-4">
                        <span><i class="fas fa-users mr-1"></i>{streamer['follower_count']} followers</span>
                        <span><i class="fas fa-music mr-1"></i>Accepting requests</span>
                    </div>
                    
                    <a href="/{streamer['username']}" 
                       class="block w-full py-2 text-center bg-purple-600 hover:bg-purple-700 rounded-lg font-medium transition">
                        Request a Song
                    </a>
                </div>
                ''' for streamer in live_streamers[:8]])}
            </div>
            
            {f'<div class="text-center mt-8"><a href="/streamers?live=true" class="text-purple-400 hover:text-purple-300 font-medium">View all {len(live_streamers)} live streamers <i class="fas fa-arrow-right ml-1"></i></a></div>' if len(live_streamers) > 8 else ''}
        </div>
    </section>
    
    <div class="section-divider"></div>
    
    <section id="features" class="py-20">
        <div class="container mx-auto px-6">
            <div class="text-center mb-16">
                <h2 class="text-4xl md:text-5xl font-bold mb-4">
                    Everything You Need to 
                    <span class="bg-gradient-to-r from-purple-400 to-pink-400 bg-clip-text text-transparent">
                        Level Up Your Stream
                    </span>
                </h2>
                <p class="text-xl text-gray-400 max-w-3xl mx-auto">
                    Professional tools that make managing song requests a breeze, 
                    while keeping your viewers engaged and coming back for more.
                </p>
            </div>
            
            <div class="feature-grid">
                <div class="glass rounded-xl p-8 hover-lift">
                    <div class="w-16 h-16 animated-gradient rounded-xl flex items-center justify-center mb-6">
                        <i class="fas fa-spotify text-2xl text-white"></i>
                    </div>
                    <h3 class="text-2xl font-bold mb-3">Multi-Platform Integration</h3>
                    <p class="text-gray-400 mb-4">
                        Seamlessly integrate with Spotify, YouTube, SoundCloud, and more. 
                        Your viewers can request from millions of songs across all platforms.
                    </p>
                    <ul class="space-y-2 text-sm text-gray-300">
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Spotify catalog search</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>YouTube video support</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Custom URL support</li>
                    </ul>
                </div>
                
                <div class="glass rounded-xl p-8 hover-lift">
                    <div class="w-16 h-16 animated-gradient rounded-xl flex items-center justify-center mb-6">
                        <i class="fas fa-dollar-sign text-2xl text-white"></i>
                    </div>
                    <h3 class="text-2xl font-bold mb-3">Smart Monetization</h3>
                    <p class="text-gray-400 mb-4">
                        Turn song requests into revenue. Set minimum tips, priority boosts, 
                        and exclusive perks for supporters.
                    </p>
                    <ul class="space-y-2 text-sm text-gray-300">
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Flexible pricing tiers</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Instant payouts</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Detailed analytics</li>
                    </ul>
                </div>
                
                <div class="glass rounded-xl p-8 hover-lift">
                    <div class="w-16 h-16 animated-gradient rounded-xl flex items-center justify-center mb-6">
                        <i class="fas fa-robot text-2xl text-white"></i>
                    </div>
                    <h3 class="text-2xl font-bold mb-3">AI-Powered Queue</h3>
                    <p class="text-gray-400 mb-4">
                        Smart queue management that balances paid requests, variety, 
                        and viewer engagement automatically.
                    </p>
                    <ul class="space-y-2 text-sm text-gray-300">
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Auto-skip duplicates</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Genre balancing</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Mood detection</li>
                    </ul>
                </div>
                
                <div class="glass rounded-xl p-8 hover-lift">
                    <div class="w-16 h-16 animated-gradient rounded-xl flex items-center justify-center mb-6">
                        <i class="fas fa-chart-line text-2xl text-white"></i>
                    </div>
                    <h3 class="text-2xl font-bold mb-3">Real-Time Analytics</h3>
                    <p class="text-gray-400 mb-4">
                        Track everything from popular songs to peak request times. 
                        Make data-driven decisions to grow your stream.
                    </p>
                    <ul class="space-y-2 text-sm text-gray-300">
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Live dashboards</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Viewer insights</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Revenue tracking</li>
                    </ul>
                </div>
                
                <div class="glass rounded-xl p-8 hover-lift">
                    <div class="w-16 h-16 animated-gradient rounded-xl flex items-center justify-center mb-6">
                        <i class="fas fa-users text-2xl text-white"></i>
                    </div>
                    <h3 class="text-2xl font-bold mb-3">Community Features</h3>
                    <p class="text-gray-400 mb-4">
                        Build a loyal community with voting, dedications, playlists, 
                        and rewards for regular viewers.
                    </p>
                    <ul class="space-y-2 text-sm text-gray-300">
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Request voting</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Loyalty rewards</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Leaderboards</li>
                    </ul>
                </div>
                
                <div class="glass rounded-xl p-8 hover-lift">
                    <div class="w-16 h-16 animated-gradient rounded-xl flex items-center justify-center mb-6">
                        <i class="fas fa-tv text-2xl text-white"></i>
                    </div>
                    <h3 class="text-2xl font-bold mb-3">Stream Integration</h3>
                    <p class="text-gray-400 mb-4">
                        Beautiful overlays for OBS, Streamlabs, and more. 
                        Chat commands, alerts, and API access included.
                    </p>
                    <ul class="space-y-2 text-sm text-gray-300">
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Custom overlays</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Chat bot commands</li>
                        <li><i class="fas fa-check text-green-500 mr-2"></i>Webhook support</li>
                    </ul>
                </div>
            </div>
        </div>
    </section>
    
    {f'''
    <div class="section-divider"></div>
    
    <section class="py-20">
        <div class="container mx-auto px-6">
            <div class="text-center mb-12">
                <h2 class="text-4xl md:text-5xl font-bold mb-4">
                    Featured 
                    <span class="bg-gradient-to-r from-purple-400 to-pink-400 bg-clip-text text-transparent">
                        Streamers
                    </span>
                </h2>
                <p class="text-xl text-gray-400">Discover amazing creators using streambeatz</p>
            </div>
            
            <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-6">
                {''.join([f"""
                <div class="glass rounded-xl p-6 hover-lift text-center">
                    <img src="{streamer['avatar_url']}" alt="{streamer['display_name']}" 
                         class="w-24 h-24 rounded-full mx-auto mb-4 ring-4 ring-purple-500/50">
                    <h3 class="font-semibold text-lg mb-1 flex items-center justify-center gap-2">
                        {streamer['display_name']}
                        {f'<span class="badge badge-partner"><i class="fas fa-crown"></i></span>' if streamer['is_partner'] else ''}
                        {f'<span class="badge badge-verified"><i class="fas fa-check"></i></span>' if streamer['is_verified'] and not streamer['is_partner'] else ''}
                    </h3>
                    <p class="text-sm text-gray-400 mb-3">@{streamer['username']}</p>
                    <p class="text-sm text-gray-300 mb-4 line-clamp-2">{streamer['bio']}</p>
                    <div class="text-sm text-gray-400 mb-4">
                        <i class="fas fa-users mr-1"></i>{streamer['follower_count']} followers
                    </div>
                    <a href="/{streamer['username']}" 
                       class="inline-block px-6 py-2 bg-purple-600/20 hover:bg-purple-600/30 rounded-full font-medium transition">
                        View Profile
                    </a>
                </div>
                """ for streamer in featured_streamers[:4]])}
            </div>
        </div>
    </section>
    ''' if featured_streamers else ''}
    
    <div class="section-divider"></div>
    
    <section id="pricing" class="py-20">
        <div class="container mx-auto px-6">
            <div class="text-center mb-16">
                <h2 class="text-4xl md:text-5xl font-bold mb-4">
                    Simple, Transparent 
                    <span class="bg-gradient-to-r from-purple-400 to-pink-400 bg-clip-text text-transparent">
                        Pricing
                    </span>
                </h2>
                <p class="text-xl text-gray-400">Free requests for everyone, tips for priority</p>
            </div>
            
            <div class="grid grid-cols-1 md:grid-cols-2 gap-8 max-w-4xl mx-auto">
                <div class="glass rounded-xl p-8 hover-lift">
                    <div class="text-center mb-6">
                        <i class="fas fa-gift text-5xl text-blue-400 mb-4"></i>
                        <h3 class="text-2xl font-bold mb-2">Free Requests</h3>
                    </div>
                    <ul class="space-y-3 mb-8">
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>10 free songs per day per streamer</span>
                        </li>
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>Basic queue position</span>
                        </li>
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>All platform integrations</span>
                        </li>
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>Standard notifications</span>
                        </li>
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>Community support</span>
                        </li>
                    </ul>
                    <div class="text-center">
                        <div class="text-3xl font-bold mb-2">$0</div>
                        <p class="text-gray-400">Always free</p>
                    </div>
                </div>
                
                <div class="glass rounded-xl p-8 hover-lift border-2 border-purple-500">
                    <div class="text-center mb-6">
                        <i class="fas fa-coins text-5xl text-purple-400 mb-4"></i>
                        <h3 class="text-2xl font-bold mb-2">Tip for Priority</h3>
                    </div>
                    <ul class="space-y-3 mb-8">
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>Skip to front of queue</span>
                        </li>
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>Higher tips = higher priority</span>
                        </li>
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>Support your favorite streamer</span>
                        </li>
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>Special on-stream recognition</span>
                        </li>
                        <li class="flex items-center">
                            <i class="fas fa-check text-green-500 mr-3"></i>
                            <span>Instant queue updates</span>
                        </li>
                    </ul>
                    <div class="text-center">
                        <div class="text-2xl font-bold mb-2">You Choose</div>
                        <p class="text-gray-400">Streamer sets minimum</p>
                    </div>
                </div>
            </div>
            
            <div class="text-center mt-12">
                <div class="glass rounded-xl p-6 max-w-2xl mx-auto">
                    <h4 class="text-xl font-bold mb-4">How Revenue Sharing Works</h4>
                    <div class="grid grid-cols-3 gap-4 text-center">
                        <div>
                            <div class="text-2xl font-bold text-green-400">70%</div>
                            <div class="text-sm text-gray-400">To Streamer</div>
                        </div>
                        <div>
                            <div class="text-2xl font-bold text-purple-400">20%</div>
                            <div class="text-sm text-gray-400">Platform Fee</div>
                        </div>
                        <div>
                            <div class="text-2xl font-bold text-blue-400">10%</div>
                            <div class="text-sm text-gray-400">Payment Processing</div>
                        </div>
                    </div>
                    <p class="text-gray-400 mt-4 text-sm">
                        Transparent fees. No hidden costs. Instant payouts available.
                </p>
            </div>
        </div>
    </section>
    
    <div class="section-divider"></div>
    
    <section class="py-20">
        <div class="container mx-auto px-6">
            <div class="glass rounded-2xl p-12 text-center">
                <h2 class="text-4xl md:text-5xl font-bold mb-6">
                    Ready to Transform Your Stream?
                </h2>
                <p class="text-xl text-gray-300 mb-8 max-w-2xl mx-auto">
                    Join thousands of streamers who've elevated their content with streambeatz. 
                    Start free, no credit card required.
                </p>
                <div class="flex flex-col sm:flex-row gap-4 justify-center">
                    <a href="/register?role=streamer" class="px-8 py-4 animated-gradient rounded-full text-white font-semibold text-lg hover-lift cta-button">
                        Start Free Trial
                        <i class="fas fa-arrow-right ml-2"></i>
                    </a>
                    <a href="/contact" class="px-8 py-4 glass rounded-full text-white font-semibold text-lg hover:bg-white/10 transition">
                        Talk to Sales
                    </a>
                </div>
            </div>
        </div>
    </section>
    
    <footer class="py-12 border-t border-gray-800">
        <div class="container mx-auto px-6">
            <div class="grid grid-cols-2 md:grid-cols-5 gap-8 mb-8">
                <div class="col-span-2">
                    <div class="flex items-center space-x-3 mb-4">
                        <div class="w-10 h-10 animated-gradient rounded-lg flex items-center justify-center">
                            <i class="fas fa-music text-white"></i>
                        </div>
                        <span class="text-2xl font-bold">streambeatz</span>
                    </div>
                    <p class="text-gray-400 mb-4">
                        The ultimate song request platform for live streamers.
                    </p>
                    <div class="flex space-x-4">
                        <a href="#" class="text-gray-400 hover:text-purple-400 transition">
                            <i class="fab fa-twitter text-xl"></i>
                        </a>
                        <a href="#" class="text-gray-400 hover:text-purple-400 transition">
                            <i class="fab fa-discord text-xl"></i>
                        </a>
                        <a href="#" class="text-gray-400 hover:text-purple-400 transition">
                            <i class="fab fa-youtube text-xl"></i>
                        </a>
                        <a href="#" class="text-gray-400 hover:text-purple-400 transition">
                            <i class="fab fa-github text-xl"></i>
                        </a>
                    </div>
                </div>
                
                <div>
                    <h4 class="font-semibold mb-4">Product</h4>
                    <ul class="space-y-2 text-gray-400">
                        <li><a href="#features" class="hover:text-purple-400 transition">Features</a></li>
                        <li><a href="#pricing" class="hover:text-purple-400 transition">Pricing</a></li>
                        <li><a href="/api-docs" class="hover:text-purple-400 transition">API Docs</a></li>
                        <li><a href="/changelog" class="hover:text-purple-400 transition">Changelog</a></li>
                    </ul>
                </div>
                
                <div>
                    <h4 class="font-semibold mb-4">Company</h4>
                    <ul class="space-y-2 text-gray-400">
                        <li><a href="/about" class="hover:text-purple-400 transition">About</a></li>
                        <li><a href="/blog" class="hover:text-purple-400 transition">Blog</a></li>
                        <li><a href="/careers" class="hover:text-purple-400 transition">Careers</a></li>
                        <li><a href="/contact" class="hover:text-purple-400 transition">Contact</a></li>
                    </ul>
                </div>
                
                <div>
                    <h4 class="font-semibold mb-4">Legal</h4>
                    <ul class="space-y-2 text-gray-400">
                        <li><a href="/privacy" class="hover:text-purple-400 transition">Privacy</a></li>
                        <li><a href="/terms" class="hover:text-purple-400 transition">Terms</a></li>
                        <li><a href="/dmca" class="hover:text-purple-400 transition">DMCA</a></li>
                        <li><a href="/cookies" class="hover:text-purple-400 transition">Cookies</a></li>
                    </ul>
                </div>
            </div>
            
            <div class="border-t border-gray-800 pt-8 text-center text-gray-400">
                <p>&copy; 2024 streambeatz. All rights reserved.</p>
            </div>
        </div>
    </footer>
    
    <script>
        document.querySelectorAll('a[href^="#"]').forEach(anchor => {{
            anchor.addEventListener('click', function (e) {{
                e.preventDefault();
                const target = document.querySelector(this.getAttribute('href'));
                if (target) {{
                    target.scrollIntoView({{
                        behavior: 'smooth',
                        block: 'start'
                    }});
                }}
            }});
        }});
        
        const observerOptions = {{
            threshold: 0.1,
            rootMargin: '0px 0px -100px 0px'
        }};
        
        const observer = new IntersectionObserver((entries) => {{
            entries.forEach(entry => {{
                if (entry.isIntersecting) {{
                    entry.target.style.opacity = '1';
                    entry.target.style.transform = 'translateY(0)';
                }}
            }});
        }}, observerOptions);
        
        document.querySelectorAll('section').forEach(section => {{
            section.style.opacity = '0';
            section.style.transform = 'translateY(50px)';
            section.style.transition = 'opacity 0.6s ease, transform 0.6s ease';
            observer.observe(section);
        }});
        
        // Mobile menu toggle function
        function toggleMobileMenu() {{
            const menu = document.getElementById('mobileMenu');
            const button = event.target.closest('button');
            const icon = button.querySelector('i');
            
            if (menu.classList.contains('hidden')) {{
                menu.classList.remove('hidden');
                icon.classList.remove('fa-bars');
                icon.classList.add('fa-times');
            }} else {{
                menu.classList.add('hidden');
                icon.classList.remove('fa-times');
                icon.classList.add('fa-bars');
            }}
        }}
        
        // Close mobile menu when clicking outside
        document.addEventListener('click', function(event) {{
            const menu = document.getElementById('mobileMenu');
            const button = document.querySelector('[onclick="document.getElementById('sidebar').classList.toggle('open'); document.getElementById('mobileBackdrop').classList.toggle('active');"]');
            
            if (menu && button && !menu.contains(event.target) && !button.contains(event.target)) {{
                menu.classList.add('hidden');
                const icon = button.querySelector('i');
                if (icon) {{
                    icon.classList.remove('fa-times');
                    icon.classList.add('fa-bars');
                }}
            }}
        }});
    </script>
    
    <!-- Demo Video Modal -->
    <div id="demoModal" class="fixed inset-0 z-50 hidden">
        <!-- Background overlay -->
        <div class="fixed inset-0 bg-black/80 backdrop-blur-sm" onclick="closeDemoModal()"></div>
        
        <!-- Modal content -->
        <div class="fixed inset-0 flex items-center justify-center p-4">
            <div class="relative w-full max-w-4xl mx-auto">
                <!-- Close button -->
                <button onclick="closeDemoModal()" class="absolute -top-12 right-0 text-white hover:text-gray-300 transition">
                    <i class="fas fa-times text-3xl"></i>
                </button>
                
                <!-- Video container -->
                <div class="relative rounded-lg overflow-hidden shadow-2xl">
                    <video id="demoVideo" 
                           controls 
                           controlsList="nodownload"
                           class="w-full h-auto"
                           poster="">
                        <source src="/demo.mp4" type="video/mp4">
                        Your browser does not support the video tag.
                    </video>
                </div>
                
                <!-- Video title -->
                <div class="mt-4 text-center">
                    <h3 class="text-xl font-bold text-white">streambeatz Demo</h3>
                    <p class="text-gray-400 mt-1">See how easy it is to manage song requests</p>
                </div>
            </div>
        </div>
    </div>
    
    <script>
        // Demo video modal functions
        function openDemoModal() {{
            const modal = document.getElementById('demoModal');
            const video = document.getElementById('demoVideo');
            
            modal.classList.remove('hidden');
            document.body.style.overflow = 'hidden'; // Prevent scrolling
            
            // Play video when modal opens
            setTimeout(() => {{
                video.play();
            }}, 100);
        }}
        
        function closeDemoModal() {{
            const modal = document.getElementById('demoModal');
            const video = document.getElementById('demoVideo');
            
            modal.classList.add('hidden');
            document.body.style.overflow = ''; // Re-enable scrolling
            
            // Pause and reset video
            video.pause();
            video.currentTime = 0;
        }}
        
        // Close modal on Escape key
        document.addEventListener('keydown', function(event) {{
            if (event.key === 'Escape') {{
                closeDemoModal();
            }}
        }});
    </script>
</body>
</html>
"""

@app.get("/login", response_class=HTMLResponse)
async def login_page(next: Optional[str] = None):
    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Login - streambeatz</title>
    <link rel="icon" type="image/x-icon" href="/favicon.ico">
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&display=swap');
        
        * {{ font-family: 'Inter', sans-serif; }}
        body {{ background: #0a0a0a; color: #ffffff; }}
        
        .glass {{
            background: rgba(255, 255, 255, 0.05);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1);
        }}
        
        .animated-gradient {{
            background: linear-gradient(-45deg, #ee7752, #e73c7e, #23a6d5, #23d5ab);
            background-size: 400% 400%;
            animation: gradient 15s ease infinite;
        }}
        
        @keyframes gradient {{
            0% {{ background-position: 0% 50%; }}
            50% {{ background-position: 100% 50%; }}
            100% {{ background-position: 0% 50%; }}
        }}
        
        .input-group {{
            position: relative;
        }}
        
        .input-group input {{
            width: 100%;
            padding: 12px 16px 12px 48px;
            background: rgba(255, 255, 255, 0.05);
            border: 1px solid rgba(255, 255, 255, 0.1);
            border-radius: 8px;
            color: white;
            transition: all 0.3s ease;
        }}
        
        .input-group input:focus {{
            outline: none;
            border-color: #8b5cf6;
            background: rgba(255, 255, 255, 0.08);
        }}
        
        .input-group i {{
            position: absolute;
            left: 16px;
            top: 50%;
            transform: translateY(-50%);
            color: #9ca3af;
        }}
        
        .social-login {{
            transition: all 0.3s ease;
        }}
        
        .social-login:hover {{
            transform: translateY(-2px);
            box-shadow: 0 5px 20px rgba(0, 0, 0, 0.3);
        }}
    </style>
</head>
<body class="min-h-screen flex items-center justify-center p-4">
    <div class="absolute inset-0 overflow-hidden">
        <div class="absolute top-20 left-20 w-72 h-72 bg-purple-500 rounded-full mix-blend-multiply filter blur-3xl opacity-20"></div>
        <div class="absolute bottom-20 right-20 w-96 h-96 bg-pink-500 rounded-full mix-blend-multiply filter blur-3xl opacity-20"></div>
    </div>
    
    <div class="w-full max-w-md relative z-10">
        <div class="text-center mb-8">
            <a href="/" class="inline-flex items-center space-x-3 mb-6">
                <div class="w-12 h-12 animated-gradient rounded-lg flex items-center justify-center">
                    <i class="fas fa-music text-white text-xl"></i>
                </div>
                <span class="text-3xl font-bold bg-gradient-to-r from-purple-400 to-pink-400 bg-clip-text text-transparent">
                    streambeatz
                </span>
            </a>
            <h2 class="text-2xl font-bold mb-2">Welcome back!</h2>
            <p class="text-gray-400">Sign in to manage your streams</p>
        </div>
        
        <div class="glass rounded-2xl p-8">
            <form id="loginForm" class="space-y-6">
                <div class="input-group">
                    <i class="fas fa-user"></i>
                    <input type="text" id="username" name="username" placeholder="Username or email" required 
                           autocomplete="username">
                </div>
                
                <div class="input-group">
                    <i class="fas fa-lock"></i>
                    <input type="password" id="password" name="password" placeholder="Password" required
                           autocomplete="current-password">
                </div>
                
                <div class="flex items-center justify-between">
                    <label class="flex items-center text-sm">
                        <input type="checkbox" id="remember" name="remember" class="mr-2">
                        <span class="text-gray-400">Remember me</span>
                    </label>
                    <a href="/forgot-password" class="text-sm text-purple-400 hover:text-purple-300">
                        Forgot password?
                    </a>
                </div>
                
                <button type="submit" class="w-full py-3 animated-gradient rounded-lg font-semibold text-white hover:opacity-90 transition">
                    Sign In
                </button>
                
                <div class="relative my-8">
                    <div class="absolute inset-0 flex items-center">
                        <div class="w-full border-t border-gray-800"></div>
                    </div>
                    <div class="relative flex justify-center text-sm">
                        <span class="px-2 bg-transparent text-gray-400">Or continue with</span>
                    </div>
                </div>
                
                <div class="grid grid-cols-3 gap-3">
                    <a href="/auth/discord/login" class="social-login glass rounded-lg py-3 flex items-center justify-center hover:bg-white/10">
                        <i class="fab fa-discord text-xl"></i>
                    </a>
                    <button type="button" class="social-login glass rounded-lg py-3 flex items-center justify-center hover:bg-white/10">
                        <i class="fab fa-twitch text-xl"></i>
                    </button>
                    <button type="button" class="social-login glass rounded-lg py-3 flex items-center justify-center hover:bg-white/10">
                        <i class="fab fa-google text-xl"></i>
                    </button>
                </div>
            </form>
            
            <div id="errorMessage" class="mt-4 p-3 bg-red-500/20 border border-red-500/50 rounded-lg text-red-300 text-sm hidden"></div>
        </div>
        
        <p class="text-center mt-6 text-gray-400">
            Don't have an account? 
            <a href="/register" class="text-purple-400 hover:text-purple-300 font-medium">
                Sign up for free
            </a>
        </p>
    </div>
    
    <script>
        document.getElementById('loginForm').addEventListener('submit', async (e) => {{
            e.preventDefault();
            
            const username = document.getElementById('username').value;
            const password = document.getElementById('password').value;
            const remember = document.getElementById('remember').checked;
            const errorDiv = document.getElementById('errorMessage');
            
            errorDiv.classList.add('hidden');
            
            try {{
                const response = await fetch('/api/auth/login', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify({{ username, password, remember_me: remember }})
                }});
                
                const data = await response.json();
                
                if (response.ok) {{
                    document.cookie = 'session_id=' + data.session_token + '; path=/; max-age=' + (remember ? 2592000 : 604800) + '; samesite=lax';
                    window.location.href = data.redirect_url || '{next or "/dashboard"}';
                }} else {{
                    errorDiv.textContent = data.detail || 'Invalid username or password';
                    errorDiv.classList.remove('hidden');
                }}
            }} catch (error) {{
                errorDiv.textContent = 'Connection error. Please try again.';
                errorDiv.classList.remove('hidden');
            }}
        }});
        
        const urlParams = new URLSearchParams(window.location.search);
        if (urlParams.get('registered') === 'true') {{
            const errorDiv = document.getElementById('errorMessage');
            errorDiv.textContent = 'Registration successful! Please log in.';
            errorDiv.classList.remove('bg-red-500/20', 'border-red-500/50', 'text-red-300');
            errorDiv.classList.add('bg-green-500/20', 'border-green-500/50', 'text-green-300');
            errorDiv.classList.remove('hidden');
        }}
    </script>
</body>
</html>
"""

@app.get("/register", response_class=HTMLResponse)
async def register_page(referral: Optional[str] = None, role: Optional[str] = None):
    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Sign Up - streambeatz</title>
    <link rel="icon" type="image/x-icon" href="/favicon.ico">
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&display=swap');
        
        * {{ font-family: 'Inter', sans-serif; }}
        body {{ background: #0a0a0a; color: #ffffff; }}
        
        .glass {{
            background: rgba(255, 255, 255, 0.05);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1);
        }}
        
        .animated-gradient {{
            background: linear-gradient(-45deg, #ee7752, #e73c7e, #23a6d5, #23d5ab);
            background-size: 400% 400%;
            animation: gradient 15s ease infinite;
        }}
        
        @keyframes gradient {{
            0% {{ background-position: 0% 50%; }}
            50% {{ background-position: 100% 50%; }}
            100% {{ background-position: 0% 50%; }}
        }}
        
        .role-card {{
            transition: all 0.3s ease;
            cursor: pointer;
        }}
        
        .role-card:hover {{
            transform: translateY(-2px);
        }}
        
        .role-card.selected {{
            background: rgba(139, 92, 246, 0.2);
            border-color: #8b5cf6;
        }}
        
        .input-group {{
            position: relative;
        }}
        
        .input-group input {{
            width: 100%;
            padding: 12px 16px 12px 48px;
            background: rgba(255, 255, 255, 0.05);
            border: 1px solid rgba(255, 255, 255, 0.1);
            border-radius: 8px;
            color: white;
            transition: all 0.3s ease;
        }}
        
        .input-group input:focus {{
            outline: none;
            border-color: #8b5cf6;
            background: rgba(255, 255, 255, 0.08);
        }}
        
        .input-group i {{
            position: absolute;
            left: 16px;
            top: 50%;
            transform: translateY(-50%);
            color: #9ca3af;
        }}
        
        .password-strength {{
            height: 4px;
            border-radius: 2px;
            margin-top: 8px;
            transition: all 0.3s ease;
        }}
        
        .terms-checkbox {{
            appearance: none;
            width: 20px;
            height: 20px;
            border: 2px solid #4b5563;
            border-radius: 4px;
            cursor: pointer;
            position: relative;
            transition: all 0.3s ease;
        }}
        
        .terms-checkbox:checked {{
            background: #8b5cf6;
            border-color: #8b5cf6;
        }}
        
        .terms-checkbox:checked::after {{
            content: '\\2713';
            position: absolute;
            color: white;
            font-size: 14px;
            left: 50%;
            top: 50%;
            transform: translate(-50%, -50%);
        }}
    </style>
</head>
<body class="min-h-screen flex items-center justify-center p-4">
    <div class="absolute inset-0 overflow-hidden">
        <div class="absolute top-20 right-20 w-96 h-96 bg-purple-500 rounded-full mix-blend-multiply filter blur-3xl opacity-20"></div>
        <div class="absolute bottom-20 left-20 w-72 h-72 bg-pink-500 rounded-full mix-blend-multiply filter blur-3xl opacity-20"></div>
    </div>
    
    <div class="w-full max-w-2xl relative z-10">
        <div class="text-center mb-8">
            <a href="/" class="inline-flex items-center space-x-3 mb-6">
                <div class="w-12 h-12 animated-gradient rounded-lg flex items-center justify-center">
                    <i class="fas fa-music text-white text-xl"></i>
                </div>
                <span class="text-3xl font-bold bg-gradient-to-r from-purple-400 to-pink-400 bg-clip-text text-transparent">
                    streambeatz
                </span>
            </a>
            <h2 class="text-3xl font-bold mb-2">Create your account</h2>
            <p class="text-gray-400">Join thousands of streamers and music lovers</p>
        </div>
        
        {f'<div class="glass rounded-lg px-6 py-3 mb-6 text-center"><i class="fas fa-gift text-green-500 mr-2"></i>Referred by a friend! You\'ll both get bonus rewards.</div>' if referral else ''}
        
        <div class="glass rounded-2xl p-8">
            <form id="registerForm" class="space-y-6">
                <div>
                    <label class="block text-sm font-medium mb-3">I want to...</label>
                    <div class="grid grid-cols-2 gap-4">
                        <div class="role-card glass rounded-xl p-6 text-center {' selected' if role == 'viewer' or role is None else ''}" onclick="selectRole('viewer')">
                            <i class="fas fa-headphones text-3xl mb-3 text-blue-400"></i>
                            <h3 class="font-semibold mb-1">Request Songs</h3>
                            <p class="text-sm text-gray-400">Support your favorite streamers</p>
                        </div>
                        <div class="role-card glass rounded-xl p-6 text-center {' selected' if role == 'streamer' else ''}" onclick="selectRole('streamer')">
                            <i class="fas fa-broadcast-tower text-3xl mb-3 text-purple-400"></i>
                            <h3 class="font-semibold mb-1">Stream Music</h3>
                            <p class="text-sm text-gray-400">Accept song requests & build community</p>
                        </div>
                    </div>
                    <input type='hidden' id='role' name='role' value='{role or "viewer"}' required>
                </div>
                
                <div class="grid grid-cols-2 gap-4">
                    <div class="input-group">
                        <i class="fas fa-user"></i>
                        <input type="text" id="username" name="username" placeholder="Username" required
                               pattern="[a-zA-Z0-9_-]{{3,50}}" title="3-50 characters, letters, numbers, hyphens, underscores only">
                    </div>
                    
                    <div class="input-group">
                        <i class="fas fa-signature"></i>
                        <input type="text" id="display_name" name="display_name" placeholder="Display Name" required>
                    </div>
                </div>
                
                <div class="input-group">
                    <i class="fas fa-envelope"></i>
                    <input type="email" id="email" name="email" placeholder="Email address (optional)">
                </div>
                
                <div>
                    <div class="input-group">
                        <i class="fas fa-lock"></i>
                        <input type="password" id="password" name="password" placeholder="Password" required
                               minlength="8">
                    </div>
                    <div id="passwordStrength" class="password-strength"></div>
                    <p class="text-xs text-gray-400 mt-2">At least 8 characters with letters and numbers</p>
                </div>
                
                <div class="input-group">
                    <i class="fas fa-lock"></i>
                    <input type="password" id="confirmPassword" placeholder="Confirm password" required>
                </div>
                
                {f'<input type="hidden" name="referral_code" value="{referral}">' if referral else ''}
                
                <div class="space-y-3">
                    <label class="flex items-start">
                        <input type="checkbox" id="tos" name="tos" class="terms-checkbox mt-0.5" required>
                        <span class="ml-3 text-sm text-gray-300">
                            I agree to the <a href="/terms" target="_blank" class="text-purple-400 hover:text-purple-300">Terms of Service</a> 
                            and <a href="/privacy" target="_blank" class="text-purple-400 hover:text-purple-300">Privacy Policy</a>
                        </span>
                    </label>
                    
                    <label class="flex items-start">
                        <input type="checkbox" id="newsletter" name="newsletter" class="terms-checkbox mt-0.5">
                        <span class="ml-3 text-sm text-gray-300">
                            Send me tips, updates, and special offers
                        </span>
                    </label>
                </div>
                
                <button type="submit" id="submitBtn" class="w-full py-3 animated-gradient rounded-lg font-semibold text-white hover:opacity-90 transition">
                    Create Account
                </button>
                
                <div class="relative my-8">
                    <div class="absolute inset-0 flex items-center">
                        <div class="w-full border-t border-gray-800"></div>
                    </div>
                    <div class="relative flex justify-center text-sm">
                        <span class="px-2 bg-transparent text-gray-400">Or sign up with</span>
                    </div>
                </div>
                
                <div class="grid grid-cols-3 gap-3">
                    <a href="/auth/discord/login" class="glass rounded-lg py-3 flex items-center justify-center hover:bg-white/10 transition">
                        <i class="fab fa-discord text-xl"></i>
                    </a>
                    <button type="button" class="glass rounded-lg py-3 flex items-center justify-center hover:bg-white/10 transition">
                        <i class="fab fa-twitch text-xl"></i>
                    </button>
                    <button type="button" class="glass rounded-lg py-3 flex items-center justify-center hover:bg-white/10 transition">
                        <i class="fab fa-google text-xl"></i>
                    </button>
                </div>
            </form>
            
            <div id="errorMessage" class="mt-4 p-3 bg-red-500/20 border border-red-500/50 rounded-lg text-red-300 text-sm hidden"></div>
        </div>
        
        <p class="text-center mt-6 text-gray-400">
            Already have an account? 
            <a href="/login" class="text-purple-400 hover:text-purple-300 font-medium">
                Sign in
            </a>
        </p>
    </div>
    
    <script>
        function selectRole(role) {{
            document.querySelectorAll('.role-card').forEach(card => {{
                card.classList.remove('selected');
            }});
            event.currentTarget.classList.add('selected');
            document.getElementById('role').value = role;
        }}
        
        function checkPasswordStrength(password) {{
            const strengthBar = document.getElementById('passwordStrength');
            let strength = 0;
            
            if (password.length >= 8) strength++;
            if (password.length >= 12) strength++;
            if (/[a-z]/.test(password) && /[A-Z]/.test(password)) strength++;
            if (/[0-9]/.test(password)) strength++;
            if (/[^a-zA-Z0-9]/.test(password)) strength++;
            
            const colors = [\'#ef4444\', \'#f59e0b\', \'#eab308\', \'#84cc16\', \'#22c55e\'];
            const widths = [\'20%\', \'40%\', \'60%\', \'80%\', \'100%\'];
            
            strengthBar.style.width = widths[strength - 1] || \'0\';
            strengthBar.style.backgroundColor = colors[strength - 1] || \'transparent\';
        }}
        
        document.getElementById(\'password\').addEventListener(\'input\', (e) => {{
            checkPasswordStrength(e.target.value);
        }});
        
        document.getElementById(\'registerForm\').addEventListener(\'submit\', async (e) => {{
            e.preventDefault();
            
            const password = document.getElementById(\'password\').value;
            const confirmPassword = document.getElementById(\'confirmPassword\').value;
            const errorDiv = document.getElementById(\'errorMessage\');
            const submitBtn = document.getElementById(\'submitBtn\');
            
            errorDiv.classList.add(\'hidden\');
            
            if (password !== confirmPassword) {{
                errorDiv.textContent = \'Passwords do not match\';
                errorDiv.classList.remove(\'hidden\');
                return;
            }}
            
            const formData = {{
                username: document.getElementById('username').value,
                email: document.getElementById('email').value || null,
                password: password,
                display_name: document.getElementById('display_name').value,
                role: document.getElementById('role').value,
                referral_code: document.querySelector('[name=\\"referral_code\\"]')?.value || null,
                tos_accepted: document.getElementById('tos').checked
            }};
            
            submitBtn.disabled = true;
            submitBtn.textContent = 'Creating account...';
            
            try {{
                const response = await fetch('/api/auth/register', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify(formData)
                }});
                
                const data = await response.json();
                
                if (response.ok) {{
                    document.cookie = 'session_id=' + data.session_token + '; path=/; max-age=604800; samesite=lax';
                    window.location.href = '/onboarding';
                }} else {{
                    errorDiv.textContent = data.detail || 'Registration failed';
                    errorDiv.classList.remove('hidden');
                    submitBtn.disabled = false;
                    submitBtn.textContent = 'Create Account';
                }}
            }} catch (error) {{
                errorDiv.textContent = 'Connection error. Please try again.';
                errorDiv.classList.remove('hidden');
                submitBtn.disabled = false;
                submitBtn.textContent = 'Create Account';
            }}
        }});
    </script>
</body>
</html>
"""

@app.get("/onboarding")
async def onboarding_page(user: dict = Depends(require_user)):
    """
    After a user registers, they are sent here.
    For now, we just redirect them to their main dashboard.
    """
    return RedirectResponse(url="/dashboard")
# END OF NEW CODE

@app.post("/api/auth/register")
async def register_user(user_data: UserRegister, db: AsyncSession = Depends(get_db)):
    if DB_AVAILABLE and db:
        existing_user = await db.execute(
            select(User).where(
                or_(
                    User.username == user_data.username.lower(),
                    and_(User.email == user_data.email, user_data.email != None)
                )
            )
        )
        if existing_user.scalar_one_or_none():
            raise HTTPException(status_code=400, detail="Username or email already exists")
        
        existing_social = await db.execute(
            select(User).where(
                or_(
                    and_(User.twitch_username == user_data.twitch_username, user_data.twitch_username != None),
                    and_(User.youtube_username == user_data.youtube_username, user_data.youtube_username != None),
                    and_(User.tiktok_username == user_data.tiktok_username, user_data.tiktok_username != None)
                )
            )
        )
        if existing_social.scalar_one_or_none():
            raise HTTPException(status_code=400, detail="Social media username already linked to another account")
    
    referral_code = generate_referral_code(user_data.username)
    referral_bonus = 0
    
    if user_data.referral_code and DB_AVAILABLE and db:
        referrer_result = await db.execute(
            select(User).where(User.referral_code == user_data.referral_code)
        )
        referrer = referrer_result.scalar_one_or_none()
        if referrer and referrer.referral_bonus_percent < 20:
            referrer.referral_bonus_percent = min(20, referrer.referral_bonus_percent + 5)
            referral_bonus = 5
            
            await create_notification(
                user_id=str(referrer.id),
                title="Referral Bonus!",
                message=f"You earned a 5% bonus from {user_data.display_name}'s signup!",
                notification_type="success",
                icon="fas fa-gift",
                db=db
            )
    
    user_id = str(uuid.uuid4())
    password_hash = hash_password(user_data.password)
    now = datetime.utcnow()
    
    if DB_AVAILABLE and db:
        new_user = User(
            id=user_id,
            username=user_data.username.lower(),
            email=user_data.email,
            password_hash=password_hash,
            display_name=user_data.display_name,
            role=user_data.role,
            bio=user_data.bio,
            # Convert empty strings to None to avoid unique constraint violations
            twitch_username=user_data.twitch_username if user_data.twitch_username else None,
            youtube_username=user_data.youtube_username if user_data.youtube_username else None,
            tiktok_username=user_data.tiktok_username if user_data.tiktok_username else None,
            stream_url=user_data.stream_url,
            referral_code=referral_code,
            referred_by_code=user_data.referral_code,
            referral_bonus_percent=referral_bonus,
            tos_accepted_at=now,
            tos_version="1.0",
            theme_preferences={"mode": "dark", "accent": "purple"},
            notification_preferences={"email": True, "push": True, "sms": False},
            privacy_settings={"show_email": False, "show_stats": True}
        )
        db.add(new_user)
        await db.commit()
        await db.refresh(new_user)
        
        if user_data.role == "streamer":
            settings = StreamerSettings(
                user_id=new_user.id,
                accepting_requests=True,
                min_tip_amount_cents=100,
                max_queue_size=100,
                priority_mode="balanced",
                overlay_theme="modern"
            )
            db.add(settings)
            await db.commit()
        
        await create_notification(
            user_id=user_id,
            title="Welcome to streambeatz!",
            message="Your account has been created. Let's get you set up!",
            notification_type="info",
            action_url="/onboarding",
            icon="fas fa-rocket",
            db=db
        )
    else:
        memory_cache["users"][user_id] = {
            "id": user_id,
            "username": user_data.username.lower(),
            "email": user_data.email,
            "password_hash": password_hash,
            "display_name": user_data.display_name,
            "role": user_data.role,
            "bio": user_data.bio,
            "referral_code": referral_code,
            "referred_by_code": user_data.referral_code,
            "referral_bonus_percent": referral_bonus,
            "balance_cents": 0,
            "total_earned_cents": 0,
            "created_at": now
        }
        
        if user_data.role == "streamer":
            memory_cache["settings"][user_id] = {
                "accepting_requests": True,
                "avg_song_seconds": 210,
                "min_tip_amount_cents": 100
            }
    
    session_token = create_session(user_id)
    
    return {
        "ok": True,
        "message": "Account created successfully",
        "session_token": session_token,
        "user_id": user_id,
        "referral_code": referral_code
    }

@app.post("/api/auth/login")
async def login_user(login_data: UserLogin, db: AsyncSession = Depends(get_db)):
    user = None
    
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(User).where(
                or_(
                    User.username == login_data.username.lower(),
                    User.email == login_data.username
                )
            )
        )
        db_user = result.scalar_one_or_none()
        if db_user and verify_password(login_data.password, db_user.password_hash):
            user = db_user
            user_id = str(user.id)
            user.last_seen = datetime.utcnow()
            await db.commit()
    else:
        for uid, u in memory_cache["users"].items():
            if (u.get("username") == login_data.username.lower() or 
                u.get("email") == login_data.username) and \
               verify_password(login_data.password, u.get("password_hash", "")):
                user = u
                user_id = uid
                break
    
    if not user:
        raise HTTPException(status_code=401, detail="Invalid username or password")
    
    session_token = create_session(user_id, login_data.remember_me)
    
    redirect_url = "/dashboard"
    if hasattr(user, 'role'):
        if user.role == "streamer":
            redirect_url = "/streamer/dashboard"
        elif user.role == "admin":
            redirect_url = "/admin/dashboard"
    
    return {
        "ok": True,
        "message": "Login successful",
        "session_token": session_token,
        "redirect_url": redirect_url
    }

@app.post("/api/auth/logout")
async def logout_user(response: Response):
    response.delete_cookie("session_id")
    return {"ok": True, "message": "Logged out successfully"}

@app.get("/auth/discord/login")
async def discord_login(next: Optional[str] = None):
    state = generate_token(16)
    params = {
        "client_id": DISCORD_CLIENT_ID,
        "redirect_uri": DISCORD_REDIRECT_URI,
        "response_type": "code",
        "scope": "identify email",
        "state": state
    }
    if next:
        params["state"] = f"{state}:{next}"
    
    url = f"https://discord.com/api/oauth2/authorize?{urlencode(params)}"
    return RedirectResponse(url)

@app.get("/auth/discord/callback")
async def discord_callback(
    code: str,
    state: Optional[str] = None,
    db: AsyncSession = Depends(get_db)
):
    next_url = "/dashboard"
    if state and ":" in state:
        _, next_url = state.split(":", 1)
    
    async with httpx.AsyncClient() as client:
        token_response = await client.post(
            "https://discord.com/api/oauth2/token",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data={
                "client_id": DISCORD_CLIENT_ID,
                "client_secret": DISCORD_CLIENT_SECRET,
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": DISCORD_REDIRECT_URI,
            }
        )
        
        if token_response.status_code != 200:
            raise HTTPException(status_code=400, detail="Failed to authenticate with Discord")
        
        token_data = token_response.json()
        access_token = token_data["access_token"]
        
        user_response = await client.get(
            "https://discord.com/api/users/@me",
            headers={"Authorization": f"Bearer {access_token}"}
        )
        discord_user = user_response.json()
    
    username = discord_user["username"].lower().replace(" ", "_")
    email = discord_user.get("email")
    
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(User).where(
                or_(
                    User.discord_id == discord_user["id"],
                    and_(User.email == email, email != None)
                )
            )
        )
        user = result.scalar_one_or_none()
        
        if not user:
            referral_code = generate_referral_code(username)
            user = User(
                username=username,
                email=email,
                discord_id=discord_user["id"],
                display_name=discord_user.get("global_name", discord_user["username"]),
                avatar_url=f"https://cdn.discordapp.com/avatars/{discord_user['id']}/{discord_user['avatar']}.png" if discord_user.get("avatar") else None,
                role="viewer",
                referral_code=referral_code,
                email_verified=discord_user.get("verified", False),
                tos_accepted_at=datetime.utcnow(),
                tos_version="1.0"
            )
            db.add(user)
            await db.commit()
            await db.refresh(user)
            
            await create_notification(
                user_id=str(user.id),
                title="Welcome to streambeatz!",
                message="Your Discord account has been linked successfully.",
                notification_type="success",
                icon="fab fa-discord",
                db=db
            )
        
        user_id = str(user.id)
    else:
        user_id = str(uuid.uuid4())
        referral_code = generate_referral_code(username)
        memory_cache["users"][user_id] = {
            "id": user_id,
            "username": username,
            "email": email,
            "discord_id": discord_user["id"],
            "display_name": discord_user.get("global_name", discord_user["username"]),
            "avatar_url": f"https://cdn.discordapp.com/avatars/{discord_user['id']}/{discord_user['avatar']}.png" if discord_user.get("avatar") else None,
            "role": "viewer",
            "referral_code": referral_code,
            "balance_cents": 0,
            "created_at": datetime.utcnow()
        }
    
    session_token = create_session(user_id)
    response = RedirectResponse(url=next_url)
    response.set_cookie("session_id", session_token, max_age=86400*30, httponly=True)
    return response

@app.get("/auth/spotify/login")
async def spotify_login(user: Dict = Depends(require_streamer)):
    """Redirect to Spotify for OAuth authorization"""
    state = generate_token(16)
    auth_url = spotify_signer.get_spotify_auth_url(state)
    return RedirectResponse(url=auth_url)

@app.get("/auth/spotify/callback")
async def spotify_callback(
    code: str,
    state: Optional[str] = None,
    error: Optional[str] = None,
    user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    """Handle Spotify OAuth callback and save tokens"""
    # Check for errors
    if error:
        return RedirectResponse(url="/streamer/dashboard?spotify_error=access_denied")
    
    try:
        # Exchange code for tokens
        token_data = await spotify_signer.get_tokens_from_code(code)
        
        if DB_AVAILABLE and db:
            # Update user's Spotify tokens
            result = await db.execute(
                select(User).where(User.id == user["id"])
            )
            db_user = result.scalar_one_or_none()
            
            if db_user:
                db_user.spotify_access_token = token_data["access_token"]
                db_user.spotify_refresh_token = token_data["refresh_token"]
                db_user.spotify_token_expires_at = token_data["expires_at"]
                await db.commit()
                
                await create_notification(
                    user_id=user["id"],
                    title="Spotify Connected!",
                    message="Your Spotify account has been linked successfully.",
                    notification_type="success",
                    icon="fab fa-spotify",
                    db=db
                )
                await db.commit()
        else:
            # Update memory cache
            if user["id"] in memory_cache["users"]:
                memory_cache["users"][user["id"]]["spotify_connected"] = True
        
        return RedirectResponse(url="/streamer/dashboard?spotify_connected=true")
        
    except Exception as e:
        logger.error(f"Spotify OAuth error: {e}")
        return RedirectResponse(url="/streamer/dashboard?spotify_error=connection_failed")

@app.post("/api/spotify/disconnect")
async def spotify_disconnect(
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """Disconnect Spotify account"""
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(User).where(User.id == user["id"])
        )
        db_user = result.scalar_one_or_none()
        
        if db_user:
            db_user.spotify_access_token = None
            db_user.spotify_refresh_token = None
            db_user.spotify_token_expires_at = None
            await db.commit()
            
            return {"ok": True, "message": "Spotify disconnected successfully"}
    else:
        if user["id"] in memory_cache["users"]:
            memory_cache["users"][user["id"]]["spotify_connected"] = False
            return {"ok": True, "message": "Spotify disconnected successfully"}
    
    return {"ok": False, "message": "Failed to disconnect Spotify"}

@app.get("/api/youtube/info")
async def get_youtube_info(
    video_id: str = Query(..., description="YouTube video ID"),
    user: Dict = Depends(require_user)
):
    """Get YouTube video information"""
    video_info = await get_youtube_video_info(video_id)
    
    if video_info:
        return video_info
    else:
        raise HTTPException(status_code=404, detail="Video not found or YouTube API unavailable")

@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard(user: Dict = Depends(require_user)):
    if user.get('role') == 'streamer':
        return RedirectResponse(url="/streamer/dashboard")
    else:
        return RedirectResponse(url="/viewer/dashboard")














@app.get("/streamer/dashboard", response_class=HTMLResponse)
async def streamer_dashboard(
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    analytics_data = {"daily": [], "totals": {}}
    queue_stats = {"total": 0, "paid": 0, "free": 0}
    recent_tips = []
    
    # Auto-sync balance on dashboard load
    if DB_AVAILABLE and db:
        # Check if we should auto-sync (max once per hour)
        last_sync_key = f"last_balance_sync:{user['id']}"
        
        if REDIS_AVAILABLE and redis_client:
            last_sync = await redis_client.get(last_sync_key)
            should_sync = last_sync is None
        else:
            # Use in-memory cache
            last_sync = memory_cache.get("sync_timestamps", {}).get(user['id'])
            should_sync = last_sync is None or (time.time() - last_sync) > 3600
        
        if should_sync:
            logger.info(f"Auto-syncing balance for user {user['username']} on dashboard load")
            sync_result = await sync_user_balance_from_analytics(user['id'], db)
            
            if sync_result.get("success"):
                # Update the user dict with new balance
                user['balance_cents'] = sync_result['new_balance_cents']
                user['total_earned_cents'] = sync_result['new_total_earned_cents']
                
                # Update last sync timestamp
                if REDIS_AVAILABLE and redis_client:
                    await redis_client.setex(last_sync_key, 3600, str(time.time()))
                else:
                    if "sync_timestamps" not in memory_cache:
                        memory_cache["sync_timestamps"] = {}
                    memory_cache["sync_timestamps"][user['id']] = time.time()
                
                logger.info(f"Auto-sync completed. New balance: ${sync_result['new_balance_cents'] / 100:.2f}")
                # Set a flag to show auto-sync status in UI
                user['auto_synced'] = True
    
    if DB_AVAILABLE and db:
        thirty_days_ago = datetime.utcnow() - timedelta(days=30)
        
        analytics_result = await db.execute(
            select(StreamerAnalytics).where(
                and_(
                    StreamerAnalytics.user_id == user['id'],
                    StreamerAnalytics.date >= thirty_days_ago
                )
            ).order_by(StreamerAnalytics.date.desc())
        )
        analytics = analytics_result.scalars().all()
        
        analytics_data["totals"] = {
            "revenue": sum(a.revenue_cents for a in analytics),
            "requests": sum(a.total_requests for a in analytics),
            "unique_viewers": sum(a.unique_requesters for a in analytics),
            "followers": sum(a.new_followers for a in analytics)
        }
        
        analytics_data["daily"] = [
            {
                "date": a.date.isoformat(),
                "revenue": a.revenue_cents,
                "requests": a.total_requests,
                "viewers": a.unique_requesters
            } for a in analytics[:7]
        ]
        
        queue_result = await db.execute(
            select(
                func.count(SongRequest.id).label('total'),
                func.sum(func.cast(SongRequest.is_paid, Integer)).label('paid')
            ).where(
                and_(
                    SongRequest.streamer_id == user['id'],
                    SongRequest.status == 'pending'
                )
            )
        )
        queue_data = queue_result.first()
        if queue_data:
            queue_stats["total"] = queue_data.total or 0
            queue_stats["paid"] = queue_data.paid or 0
            queue_stats["free"] = queue_stats["total"] - queue_stats["paid"]
        
        tips_result = await db.execute(
            select(SongRequest).where(
                and_(
                    SongRequest.streamer_id == user['id'],
                    SongRequest.is_paid == True,
                    SongRequest.status == 'played'
                )
            ).order_by(SongRequest.played_at.desc()).limit(5)
        )
        recent_tips = [
            {
                "amount": req.total_amount_cents,
                "track": req.track_name,
                "submitter": req.submitter_display,
                "date": req.played_at.isoformat() if req.played_at else ""
            } for req in tips_result.scalars().all()
        ]

    # Dynamically set initial live status based on user data
    is_live_initial = user.get('is_live', False)
    live_dot_class = "bg-green-500" if is_live_initial else "bg-gray-500"
    live_text = "Live" if is_live_initial else "Offline"
    live_text_class = "text-green-500" if is_live_initial else "text-gray-500"
    live_button_text = "Go Offline" if is_live_initial else "Go Live"
    
    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Streamer Dashboard - streambeatz</title>
    <link rel="icon" type="image/x-icon" href="/favicon.ico">
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <script src="https://sdk.scdn.co/spotify-player.js"></script>
    <script src="https://www.youtube.com/iframe_api"></script>
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&display=swap');
        
        * {{ font-family: 'Inter', sans-serif; }}
        body {{ background: #0a0a0a; color: #ffffff; }}
        
        .glass {{
            background: rgba(255, 255, 255, 0.05);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1);
        }}
        
        .glass-dark {{
            background: rgba(0, 0, 0, 0.5);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1);
        }}
        
        .animated-gradient {{
            background: linear-gradient(-45deg, #ee7752, #e73c7e, #23a6d5, #23d5ab);
            background-size: 400% 400%;
            animation: gradient 15s ease infinite;
        }}
        
        @keyframes gradient {{
            0% {{ background-position: 0% 50%; }}
            50% {{ background-position: 100% 50%; }}
            100% {{ background-position: 0% 50%; }}
        }}
        
        .stat-card {{
            transition: all 0.3s ease;
        }}
        
        .stat-card:hover {{
            transform: translateY(-2px);
            box-shadow: 0 10px 30px rgba(139, 92, 246, 0.2);
        }}
        
        .request-item {{
            transition: all 0.3s ease;
        }}
        
        .request-item:hover {{
            background: rgba(139, 92, 246, 0.1);
        }}
        
        .sidebar {{
            width: 280px;
            transition: all 0.3s ease;
        }}
        
        .sidebar-collapsed {{
            width: 80px;
        }}
        
        .mobile-sidebar {{
            transform: translateX(-100%);
            transition: transform 0.3s ease;
        }}
        
        .mobile-sidebar.open {{
            transform: translateX(0);
        }}
        
        .mobile-backdrop {{
            display: none;
        }}
        
        .mobile-backdrop.active {{
            display: block;
        }}
        
        @media (min-width: 1024px) {{
            .mobile-sidebar {{
                transform: translateX(0) !important;
            }}
        }}
        
        .sidebar-item {{
            transition: all 0.3s ease;
            cursor: pointer;
        }}
        
        .sidebar-item:hover {{
            background: rgba(139, 92, 246, 0.2);
        }}
        
        .sidebar-item.active {{
            background: rgba(139, 92, 246, 0.3);
            border-left: 3px solid #8b5cf6;
        }}
        
        ::-webkit-scrollbar {{
            width: 10px;
        }}
        
        ::-webkit-scrollbar-track {{
            background: #1a1a1a;
        }}
        
        ::-webkit-scrollbar-thumb {{
            background: #4c1d95;
            border-radius: 5px;
        }}
        
        .pulse-dot {{
            animation: pulse 2s ease-in-out infinite;
        }}
        
        /* Toggle Switch Styles */
        .toggle-switch {{
            position: relative;
            display: inline-block;
            width: 50px;
            height: 24px;
        }}
        
        .toggle-switch input {{
            opacity: 0;
            width: 0;
            height: 0;
        }}
        
        .toggle-slider {{
            position: absolute;
            cursor: pointer;
            top: 0;
            left: 0;
            right: 0;
            bottom: 0;
            background-color: #4a5568;
            transition: .4s;
            border-radius: 34px;
        }}
        
        .toggle-slider:before {{
            position: absolute;
            content: "";
            height: 18px;
            width: 18px;
            left: 3px;
            bottom: 3px;
            background-color: white;
            transition: .4s;
            border-radius: 50%;
        }}
        
        input:checked + .toggle-slider {{
            background-color: #10b981;
        }}
        
        input:checked + .toggle-slider:before {{
            transform: translateX(26px);
        }}
        
        @keyframes pulse {{
            0%, 100% {{ opacity: 1; }}
            50% {{ opacity: 0.5; }}
        }}
        
        .tab-content {{
            animation: fadeIn 0.3s ease-in-out;
        }}
        
        @keyframes fadeIn {{
            from {{ opacity: 0; transform: translateY(10px); }}
            to {{ opacity: 1; transform: translateY(0); }}
        }}
        
        .hidden {{
            display: none !important;
        }}
        
        .modal {{
            backdrop-filter: blur(10px);
            animation: fadeIn 0.3s ease-out;
        }}
        
        .modal-content {{
            animation: slideIn 0.3s ease-out;
        }}
        
        @keyframes fadeIn {{
            from {{ opacity: 0; }}
            to {{ opacity: 1; }}
        }}
        
        @keyframes slideIn {{
            from {{ transform: scale(0.9) translateY(-20px); opacity: 0; }}
            to {{ transform: scale(1) translateY(0); opacity: 1; }}
        }}
        
        /* Custom styling for range sliders */
        .slider {{
            -webkit-appearance: none;
            appearance: none;
            background: transparent;
            cursor: pointer;
        }}
        
        .slider::-webkit-slider-track {{
            background: #374151;
            height: 8px;
            border-radius: 4px;
        }}
        
        .slider::-webkit-slider-thumb {{
            -webkit-appearance: none;
            appearance: none;
            background: #DC2626;
            width: 16px;
            height: 16px;
            border-radius: 50%;
            cursor: pointer;
            margin-top: -4px;
        }}
        
        .slider::-moz-range-track {{
            background: #374151;
            height: 8px;
            border-radius: 4px;
        }}
        
        .slider::-moz-range-thumb {{
            background: #DC2626;
            width: 16px;
            height: 16px;
            border-radius: 50%;
            cursor: pointer;
            border: none;
        }}
        
        #youtube-progress::-webkit-slider-thumb {{
            background: #DC2626;
        }}
        
        #youtube-progress::-moz-range-thumb {{
            background: #DC2626;
        }}
        
        #youtube-volume::-webkit-slider-thumb {{
            background: #EF4444;
            width: 12px;
            height: 12px;
            margin-top: -2px;
        }}
        
        #youtube-volume::-moz-range-thumb {{
            background: #EF4444;
            width: 12px;
            height: 12px;
        }}
        
        /* Spotify slider styling */
        .spotify-slider::-webkit-slider-thumb {{
            background: #1DB954;
        }}
        
        .spotify-slider::-moz-range-thumb {{
            background: #1DB954;
        }}
        
        #spotify-progress::-webkit-slider-thumb {{
            background: #1DB954;
        }}
        
        #spotify-progress::-moz-range-thumb {{
            background: #1DB954;
        }}
        
        /* Custom audio slider styling */
        .custom-audio-slider::-webkit-slider-thumb {{
            appearance: none;
            width: 20px;
            height: 20px;
            border-radius: 50%;
            background: #8b5cf6;
            cursor: pointer;
            border: none;
            box-shadow: 0 2px 4px rgba(139, 92, 246, 0.3);
        }}
        
        .custom-audio-slider::-moz-range-thumb {{
            width: 20px;
            height: 20px;
            border-radius: 50%;
            background: #8b5cf6;
            cursor: pointer;
            border: none;
            box-shadow: 0 2px 4px rgba(139, 92, 246, 0.3);
        }}
        
        .custom-audio-slider {{
            pointer-events: auto !important;
            cursor: pointer !important;
        }}
        
        .custom-audio-slider::-webkit-slider-track {{
            background: #374151;
            height: 8px;
            border-radius: 4px;
        }}
        
        .custom-audio-slider::-moz-range-track {{
            background: #374151;
            height: 8px;
            border-radius: 4px;
            border: none;
        }}
        
        #custom-audio-progress::-webkit-slider-thumb {{
            background: #8b5cf6;
        }}
        
        #custom-audio-progress::-moz-range-thumb {{
            background: #8b5cf6;
        }}
        
        #custom-audio-volume::-webkit-slider-thumb {{
            background: #8b5cf6;
        }}
        
        #custom-audio-volume::-moz-range-thumb {{
            background: #8b5cf6;
        }}
        
        #spotify-volume::-webkit-slider-thumb {{
            background: #22C55E;
            width: 12px;
            height: 12px;
            margin-top: -2px;
        }}
        
        #spotify-volume::-moz-range-thumb {{
            background: #22C55E;
            width: 12px;
            height: 12px;
        }}
    </style>
</head>
<body class="flex h-screen overflow-hidden">
    <!-- Mobile backdrop -->
    <div id="mobileBackdrop" class="mobile-backdrop fixed inset-0 bg-black bg-opacity-50 z-40 lg:hidden"></div>
    
    <aside id="sidebar" class="sidebar mobile-sidebar lg:transform-none glass-dark flex flex-col fixed lg:relative z-50 h-full">
        <div class="p-6">
            <a href="/" class="flex items-center space-x-3">
                <div class="w-10 h-10 animated-gradient rounded-lg flex items-center justify-center">
                    <i class="fas fa-music text-white"></i>
                </div>
                <span class="text-xl font-bold sidebar-text">streambeatz</span>
            </a>
        </div>
        
        <nav class="flex-1 px-4">
            <a class="sidebar-item active flex items-center space-x-3 px-4 py-3 rounded-lg mb-2" data-tab="dashboard">
                <i class="fas fa-home text-purple-400"></i>
                <span class="sidebar-text">Dashboard</span>
            </a>
            <a class="sidebar-item flex items-center space-x-3 px-4 py-3 rounded-lg mb-2" data-tab="queue">
                <i class="fas fa-list text-purple-400"></i>
                <span class="sidebar-text">Queue</span>
            </a>
            <a class="sidebar-item flex items-center space-x-3 px-4 py-3 rounded-lg mb-2" data-tab="played-songs">
                <i class="fas fa-history text-purple-400"></i>
                <span class="sidebar-text">Played Songs</span>
            </a>
            <a class="sidebar-item flex items-center space-x-3 px-4 py-3 rounded-lg mb-2" data-tab="analytics">
                <i class="fas fa-chart-line text-purple-400"></i>
                <span class="sidebar-text">Analytics</span>
            </a>
            <a class="sidebar-item flex items-center space-x-3 px-4 py-3 rounded-lg mb-2" data-tab="settings">
                <i class="fas fa-cog text-purple-400"></i>
                <span class="sidebar-text">Settings</span>
            </a>
            <a class="sidebar-item flex items-center space-x-3 px-4 py-3 rounded-lg mb-2" data-tab="overlay">
                <i class="fas fa-tv text-purple-400"></i>
                <span class="sidebar-text">Overlay</span>
            </a>
            <a class="sidebar-item flex items-center space-x-3 px-4 py-3 rounded-lg mb-2" data-tab="payouts">
                <i class="fas fa-dollar-sign text-purple-400"></i>
                <span class="sidebar-text">Payouts</span>
            </a>
            <a class="sidebar-item flex items-center space-x-3 px-4 py-3 rounded-lg mb-2" data-tab="profile">
                <i class="fas fa-user text-purple-400"></i>
                <span class="sidebar-text">Profile</span>
            </a>
        </nav>
        
        <div class="p-4">
            <div class="glass rounded-lg p-4 mb-4">
                <div class="flex items-center justify-between mb-2">
                    <span class="text-sm text-gray-400">Live Status</span>
                    <div class="flex items-center">
                        <div id="live-status-dot" class="w-2 h-2 rounded-full pulse-dot mr-2 {live_dot_class}"></div>
                        <span id="live-status-text" class="text-sm {live_text_class}">{live_text}</span>
                    </div>
                </div>
                <button id="live-toggle-button" class="w-full py-2 bg-purple-600 hover:bg-purple-700 rounded-lg text-sm font-medium transition">
                    {live_button_text}
                </button>
            </div>
            
            <div class="flex items-center space-x-3">
                <img id="profilePictureClick" src="{user.get('avatar_url') or f"https://api.dicebear.com/7.x/avataaars/svg?seed={user['username']}"}" 
                     alt="{user['display_name']}" class="w-10 h-10 rounded-full cursor-pointer hover:ring-2 hover:ring-purple-500 transition-all duration-200">
                <div class="sidebar-text">
                    <div class="font-medium">{user['display_name']}</div>
                    <div class="text-xs text-gray-400">@{user['username']}</div>
                </div>
            </div>
        </div>
    </aside>
    
    <main class="flex-1 overflow-y-auto">
        <header class="glass-dark px-4 lg:px-8 py-4 flex items-center justify-between">
            <!-- Mobile menu button -->
            <button id="mobileMenuBtn" class="lg:hidden glass rounded-lg p-2 hover:bg-white/10 transition mr-4">
                <i class="fas fa-bars"></i>
            </button>
            <div>
                <h1 class="text-xl lg:text-2xl font-bold">Welcome back, {user['display_name']}!</h1>
                <p class="text-gray-400 text-sm lg:text-base hidden sm:block">Here's what's happening with your streams today.</p>
            </div>
            
            <div class="flex items-center space-x-2 lg:space-x-4">
                <button class="glass rounded-lg px-2 lg:px-4 py-2 flex items-center space-x-2 hover:bg-white/10 transition">
                    <i class="fas fa-external-link-alt"></i>
                    <span class="hidden sm:inline">View Public Page</span>
                </button>
                <button class="glass rounded-lg p-2 hover:bg-white/10 transition">
                    <i class="fas fa-sign-out-alt"></i>
                </button>
            </div>
        </header>
        
        <div class="p-4 lg:p-8">
            <!-- Tab Content -->
            <div id="tab-dashboard" class="tab-content">
                <!-- Stats Overview -->
                <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4 lg:gap-6 mb-6 lg:mb-8">
                    <!-- FIX: Earnings card now uses total_earned_cents -->
                    <div class="stat-card glass rounded-xl p-6" id="earnings-card">
                        <div class="flex items-center justify-between mb-4">
                            <div class="w-12 h-12 bg-purple-500/20 rounded-lg flex items-center justify-center">
                                <i class="fas fa-dollar-sign text-purple-500 text-xl"></i>
                            </div>
                            <div class="flex items-center space-x-2">
                                <button id="blur-earnings-toggle" class="text-gray-400 hover:text-purple-400 transition-colors p-1 rounded">
                                    <i class="fas fa-eye text-sm" id="blur-earnings-icon"></i>
                                </button>
                                <span class="text-xs text-gray-400">Lifetime</span>
                            </div>
                        </div>
                        <div class="text-3xl font-bold mb-1" id="earnings-amount">${(user.get('total_earned_cents', 0) / 100):.2f}</div>
                        <div class="text-sm text-gray-400">Total Earnings</div>
                        <div class="mt-4 flex items-center text-xs">
                            <i class="fas fa-arrow-up text-green-500 mr-1"></i>
                            <span class="text-green-500">+12.5%</span>
                            <span class="text-gray-500 ml-1">from yesterday</span>
                        </div>
                    </div>
                    
                    <!-- FIX: Requests card now uses lifetime_requests_received -->
                    <div class="stat-card glass rounded-xl p-6">
                        <div class="flex items-center justify-between mb-4">
                            <div class="w-12 h-12 bg-blue-500/20 rounded-lg flex items-center justify-center">
                                <i class="fas fa-music text-blue-500 text-xl"></i>
                            </div>
                            <span class="text-xs text-gray-400">Lifetime</span>
                        </div>
                        <div class="text-3xl font-bold mb-1">{user.get('lifetime_requests_received', 0)}</div>
                        <div class="text-sm text-gray-400">Total Requests</div>
                        <div class="mt-4 flex items-center justify-between text-xs">
                            <span class="text-gray-500">{queue_stats['total']} in queue</span>
                        </div>
                    </div>
                    
                    <div class="stat-card glass rounded-xl p-6">
                        <div class="flex items-center justify-between mb-4">
                            <div class="w-12 h-12 bg-green-500/20 rounded-lg flex items-center justify-center">
                                <i class="fas fa-users text-green-500 text-xl"></i>
                            </div>
                            <span class="text-xs text-gray-400">Live</span>
                        </div>
                        <div class="text-3xl font-bold mb-1">{user.get('viewer_count', 0)}</div>
                        <div class="text-sm text-gray-400">Viewers</div>
                        <div class="mt-4 text-xs text-gray-500">
                            Peak: {user.get('peak_viewers', 0)} today
                        </div>
                    </div>
                    
                    <div class="stat-card glass rounded-xl p-6">
                        <div class="flex items-center justify-between mb-4">
                            <div class="w-12 h-12 bg-pink-500/20 rounded-lg flex items-center justify-center">
                                <i class="fas fa-heart text-pink-500 text-xl"></i>
                            </div>
                            <span class="text-xs text-gray-400">Total</span>
                        </div>
                        <div class="text-3xl font-bold mb-1">{len(user.get('followers', []))}</div>
                        <div class="text-sm text-gray-400">Followers</div>
                        <div class="mt-4 flex items-center text-xs">
                            <i class="fas fa-arrow-up text-green-500 mr-1"></i>
                            <span class="text-green-500">+{analytics_data['totals'].get('followers', 0)}</span>
                            <span class="text-gray-500 ml-1">this month</span>
                        </div>
                    </div>
                </div>
                
                <!-- Song Requests Dashboard Layout -->
                <div class="grid grid-cols-1 lg:grid-cols-2 gap-4 lg:gap-6">
                    <!-- Free Songs (Left) -->
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <div class="flex items-center justify-between mb-4 lg:mb-6">
                            <h2 class="text-lg lg:text-xl font-bold flex items-center">
                                <i class="fas fa-gift text-blue-400 mr-2"></i>
                                Free Requests
                            </h2>
                            <span id="home-free-count" class="text-sm text-gray-400">{queue_stats['free']} songs</span>
                        </div>
                        <div id="freeRequestsList" class="space-y-3 max-h-96 overflow-y-auto">
                            <div class="text-gray-400 text-center py-8">
                                <i class="fas fa-music text-4xl mb-3 opacity-50"></i>
                                <p>No free requests</p>
                            </div>
                        </div>
                    </div>
                    
                    <!-- Paid Songs (Right) -->
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <div class="flex items-center justify-between mb-4 lg:mb-6">
                            <h2 class="text-lg lg:text-xl font-bold flex items-center">
                                <i class="fas fa-dollar-sign text-green-400 mr-2"></i>
                                Paid Requests
                            </h2>
                            <span id="home-paid-count" class="text-sm text-gray-400">{queue_stats['paid']} songs</span>
                        </div>
                        <div id="paidRequestsList" class="space-y-3 max-h-96 overflow-y-auto">
                            <div class="text-gray-400 text-center py-8">
                                <i class="fas fa-dollar-sign text-4xl mb-3 opacity-50"></i>
                                <p>No paid requests</p>
                            </div>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Queue Tab -->
            <div id="tab-queue" class="tab-content hidden">
                <div class="glass rounded-xl p-4 lg:p-6">
                    <div class="flex items-center justify-between mb-4 lg:mb-6">
                        <h2 class="text-lg lg:text-xl font-bold">Song Queue Management</h2>
                        <div class="flex space-x-2">
                            <button id="clear-queue-button" class="px-4 py-2 bg-red-600 hover:bg-red-700 rounded-lg text-sm transition">
                                Clear All
                            </button>
                            <button id="refresh-queue-button" class="px-4 py-2 glass hover:bg-white/10 rounded-lg text-sm transition">
                                <i class="fas fa-sync-alt mr-1"></i> Refresh
                            </button>
                        </div>
                    </div>
                    
                    <!-- Spotify Player Controls -->
                    <div id="spotify-player-container" class="hidden glass rounded-lg p-4 mb-4">
                        <div class="flex items-center justify-between mb-3">
                            <div class="flex items-center space-x-3">
                                <i class="fab fa-spotify text-green-500 text-2xl"></i>
                                <div>
                                    <h3 id="spotify-track-title" class="font-semibold text-sm">No track playing</h3>
                                    <p id="spotify-artist-name" class="text-xs text-gray-400">-</p>
                                </div>
                            </div>
                            <button onclick="toggleSpotifyPlayer()" class="p-2 hover:bg-white/10 rounded-lg transition">
                                <i class="fas fa-times"></i>
                            </button>
                        </div>
                        
                        <div class="space-y-3">
                            <!-- Player controls -->
                            <div class="flex items-center justify-center space-x-4">
                                <button onclick="seekSpotify(-10)" class="p-2 hover:bg-white/10 rounded-lg transition" title="Rewind 10s">
                                    <i class="fas fa-backward"></i>
                                </button>
                                <button id="spotify-play-button" onclick="toggleSpotifyPlayback()" class="p-3 bg-green-600 hover:bg-green-700 rounded-full transition" title="Play/Pause">
                                    <i class="fas fa-play"></i>
                                </button>
                                <button onclick="seekSpotify(10)" class="p-2 hover:bg-white/10 rounded-lg transition" title="Forward 10s">
                                    <i class="fas fa-forward"></i>
                                </button>
                            </div>
                            
                            <!-- Progress bar -->
                            <div class="space-y-1">
                                <div class="flex items-center justify-between text-xs text-gray-400">
                                    <span id="spotify-current-time">0:00</span>
                                    <span id="spotify-duration">0:00</span>
                                </div>
                                <div class="relative">
                                    <input type="range" id="spotify-progress" min="0" max="100" value="0" 
                                           class="w-full h-2 bg-gray-700 rounded-lg appearance-none cursor-pointer slider spotify-slider"
                                           oninput="onSpotifySeek(this.value)">
                                </div>
                            </div>
                            
                            <!-- Volume control -->
                            <div class="flex items-center space-x-3">
                                <button onclick="toggleSpotifyMute()" class="p-2 hover:bg-white/10 rounded-lg transition">
                                    <i id="spotify-volume-icon" class="fas fa-volume-up"></i>
                                </button>
                                <input type="range" id="spotify-volume" min="0" max="100" value="50" 
                                       class="flex-1 h-2 bg-gray-700 rounded-lg appearance-none cursor-pointer slider spotify-slider"
                                       oninput="setSpotifyVolume(this.value)">
                            </div>
                        </div>
                    </div>
                    
                    <!-- Custom Audio Player Controls -->
                    <div id="custom-audio-player-container" class="hidden glass rounded-lg p-4 mb-4">
                        <div class="flex items-center justify-between mb-3">
                            <div class="flex items-center space-x-3">
                                <i class="fas fa-music text-purple-500 text-2xl"></i>
                                <div>
                                    <h3 id="custom-audio-track-title" class="font-semibold text-sm">No track playing</h3>
                                    <p id="custom-audio-artist-name" class="text-xs text-gray-400">-</p>
                                </div>
                            </div>
                            <button onclick="toggleCustomAudioPlayer()" class="p-2 hover:bg-white/10 rounded-lg transition">
                                <i class="fas fa-times"></i>
                            </button>
                        </div>
                        
                        <div class="space-y-3">
                            <!-- Player controls -->
                            <div class="flex items-center justify-center space-x-4">
                                <button onclick="seekCustomAudio(-10)" class="p-2 hover:bg-white/10 rounded-lg transition" title="Rewind 10s">
                                    <i class="fas fa-backward"></i>
                                </button>
                                <button id="custom-audio-play-button" onclick="toggleCustomAudioPlayback()" class="p-3 bg-purple-600 hover:bg-purple-700 rounded-full transition" title="Play/Pause">
                                    <i class="fas fa-play"></i>
                                </button>
                                <button onclick="seekCustomAudio(10)" class="p-2 hover:bg-white/10 rounded-lg transition" title="Forward 10s">
                                    <i class="fas fa-forward"></i>
                                </button>
                            </div>
                            
                            <!-- Progress bar -->
                            <div class="space-y-1">
                                <div class="flex items-center justify-between text-xs text-gray-400">
                                    <span id="custom-audio-current-time">0:00</span>
                                    <span id="custom-audio-duration">0:00</span>
                                </div>
                                <div class="relative">
                                    <input type="range" id="custom-audio-progress" min="0" max="100" value="0" 
                                           class="w-full h-2 bg-gray-700 rounded-lg appearance-none cursor-pointer slider custom-audio-slider">
                                </div>
                            </div>
                            
                            <!-- Volume control -->
                            <div class="flex items-center space-x-3">
                                <button onclick="toggleCustomAudioMute()" class="p-2 hover:bg-white/10 rounded-lg transition">
                                    <i id="custom-audio-volume-icon" class="fas fa-volume-up"></i>
                                </button>
                                <input type="range" id="custom-audio-volume" min="0" max="100" value="50" 
                                       class="flex-1 h-2 bg-gray-700 rounded-lg appearance-none cursor-pointer slider custom-audio-slider">
                            </div>
                        </div>
                    </div>
                    
                    <!-- Hidden Custom Audio Element -->
                    <audio id="custom-audio-element" preload="none" style="display: none;"></audio>
                    
                    <!-- YouTube Player Controls -->
                    <div id="youtube-player-container" class="hidden glass rounded-lg p-4 mb-4">
                        <div class="flex items-center justify-between mb-3">
                            <div class="flex items-center space-x-3">
                                <i class="fab fa-youtube text-red-500 text-2xl"></i>
                                <div>
                                    <h3 id="youtube-track-title" class="font-semibold text-sm">No track playing</h3>
                                    <p id="youtube-channel-name" class="text-xs text-gray-400">-</p>
                                </div>
                            </div>
                            <button onclick="toggleYouTubePlayer()" class="p-2 hover:bg-white/10 rounded-lg transition">
                                <i class="fas fa-times"></i>
                            </button>
                        </div>
                        
                        <div class="space-y-3">
                            <!-- Player controls -->
                            <div class="flex items-center justify-center space-x-4">
                                <button onclick="seekYouTube(-10)" class="p-2 hover:bg-white/10 rounded-lg transition" title="Rewind 10s">
                                    <i class="fas fa-backward"></i>
                                </button>
                                <button id="youtube-play-button" onclick="toggleYouTubePlayback()" class="p-3 bg-red-600 hover:bg-red-700 rounded-full transition" title="Play/Pause">
                                    <i class="fas fa-play"></i>
                                </button>
                                <button onclick="seekYouTube(10)" class="p-2 hover:bg-white/10 rounded-lg transition" title="Forward 10s">
                                    <i class="fas fa-forward"></i>
                                </button>
                            </div>
                            
                            <!-- Progress bar -->
                            <div class="space-y-1">
                                <div class="flex items-center justify-between text-xs text-gray-400">
                                    <span id="youtube-current-time">0:00</span>
                                    <span id="youtube-duration">0:00</span>
                                </div>
                                <div class="relative">
                                    <input type="range" id="youtube-progress" min="0" max="100" value="0" 
                                           class="w-full h-2 bg-gray-700 rounded-lg appearance-none cursor-pointer slider"
                                           oninput="onYouTubeSeek(this.value)">
                                </div>
                            </div>
                            
                            <!-- Volume control -->
                            <div class="flex items-center space-x-3">
                                <button onclick="toggleYouTubeMute()" class="p-2 hover:bg-white/10 rounded-lg transition">
                                    <i id="youtube-volume-icon" class="fas fa-volume-up"></i>
                                </button>
                                <input type="range" id="youtube-volume" min="0" max="100" value="50" 
                                       class="flex-1 h-2 bg-gray-700 rounded-lg appearance-none cursor-pointer slider"
                                       oninput="setYouTubeVolume(this.value)">
                            </div>
                        </div>
                    </div>
                    
                    <!-- Hidden YouTube Player -->
                    <div id="youtube-player" style="display: none;"></div>
                    
                    <div id="fullQueueList" class="space-y-3">
                        <div class="text-gray-400 text-center py-8">
                            <i class="fas fa-music text-4xl mb-3 opacity-50"></i>
                            <p>No songs in queue</p>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Played Songs Tab -->
            <div id="tab-played-songs" class="tab-content hidden">
                <div class="space-y-6">
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <div class="flex items-center justify-between mb-4 lg:mb-6">
                            <h2 class="text-lg lg:text-xl font-bold">Played Songs History</h2>
                            <div class="flex space-x-2">
                                <button id="clear-played-songs-button" class="px-4 py-2 bg-red-600 hover:bg-red-700 rounded-lg text-sm transition">
                                    Clear All
                                </button>
                                <button id="refresh-played-songs-button" class="px-4 py-2 glass hover:bg-white/10 rounded-lg text-sm transition">
                                    <i class="fas fa-sync-alt mr-1"></i> Refresh
                                </button>
                            </div>
                        </div>
                        
                        <div id="played-songs-list" class="space-y-3">
                            <div class="text-center text-gray-400 py-8">
                                <i class="fas fa-history text-4xl mb-3 opacity-50"></i>
                                <p>No songs played yet</p>
                                <p class="text-sm">Songs will appear here after they're marked as played</p>
                            </div>
                        </div>
                        
                        <!-- Load More Button -->
                        <div id="load-more-played-songs" class="hidden text-center mt-6">
                            <button class="px-6 py-2 glass hover:bg-white/10 rounded-lg transition">
                                Load More
                            </button>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Settings Tab -->
            <div id="tab-settings" class="tab-content hidden">
                <div class="space-y-6">
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <h2 class="text-lg lg:text-xl font-bold mb-4">Request Settings</h2>
                        <div class="grid grid-cols-1 md:grid-cols-2 gap-6">
                            <div>
                                <label class="block text-sm font-medium mb-2">Minimum Tip Amount</label>
                                <div class="flex items-center space-x-2">
                                    <span class="text-gray-400">$</span>
                                    <input type="number" id="minTipAmount" value="1.00" step="0.25" min="0" 
                                           class="glass rounded-lg px-3 py-2 w-full" placeholder="1.00">
                                </div>
                            </div>
                            <div>
                                <label class="block text-sm font-medium mb-2">Request Status</label>
                                <div class="glass rounded-lg p-3 flex items-center justify-between">
                                    <div class="flex items-center space-x-3">
                                        <i id="requestStatusIcon" class="fas fa-circle-{'check' if user.get('streamer_settings', {}).get('accepting_requests', True) else 'xmark'} text-{'green' if user.get('streamer_settings', {}).get('accepting_requests', True) else 'red'}-500 text-xl"></i>
                                        <span id="requestStatusText">{'Accepting Requests' if user.get('streamer_settings', {}).get('accepting_requests', True) else 'Not Accepting Requests'}</span>
                                    </div>
                                    <label class="toggle-switch">
                                        <input type="checkbox" id="toggleRequestsBtn" {'checked' if user.get('streamer_settings', {}).get('accepting_requests', True) else ''}>
                                        <span class="toggle-slider"></span>
                                    </label>
                                </div>
                            </div>
                        </div>
                        
                        <div class="mt-6 pt-6 border-t border-gray-700">
                            <button id="save-settings-button" class="px-6 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition">
                                Save Settings
                            </button>
                            <span id="settings-saved-indicator" class="ml-4 text-green-500 opacity-0 transition-opacity">Saved!</span>
                        </div>
                    </div>
                    
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <h2 class="text-lg lg:text-xl font-bold mb-4">Advanced Settings</h2>
                        <div class="space-y-4">
                            <div>
                                <label class="flex items-center space-x-3">
                                    <input type="checkbox" class="w-4 h-4 text-purple-600 rounded">
                                    <span>Allow explicit content</span>
                                </label>
                            </div>
                            <div>
                                <label class="flex items-center space-x-3">
                                    <input type="checkbox" class="w-4 h-4 text-purple-600 rounded">
                                    <span>Allow duplicate requests</span>
                                </label>
                            </div>
                            <div>
                                <label class="flex items-center space-x-3">
                                    <input type="checkbox" class="w-4 h-4 text-purple-600 rounded" checked>
                                    <span>Viewer voting enabled</span>
                                </label>
                            </div>
                            <!-- TODO: Re-enable after migration:
                            <div>
                                <label class="flex items-center space-x-3">
                                    <input type="checkbox" id="hide-earnings-card" class="w-4 h-4 text-purple-600 rounded">
                                    <span>Hide earnings card</span>
                                </label>
                                <p class="text-xs text-gray-400 mt-1">Completely hide the Total Earnings card from dashboard</p>
                            </div>
                            -->
                        </div>
                    </div>
                    
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <h2 class="text-lg lg:text-xl font-bold mb-4">Custom Audio Library</h2>
                        <div class="space-y-4">
                            <p class="text-sm text-gray-400">Upload your own audio files to use in your stream. Files can be played but not downloaded by viewers.</p>
                            
                            <!-- Upload Form -->
                            <form id="custom-audio-upload-form" class="space-y-4">
                                <div class="grid grid-cols-1 md:grid-cols-2 gap-4">
                                    <div>
                                        <label class="block text-sm font-medium mb-2">Audio File</label>
                                        <input type="file" id="audio-file" name="file" accept=".mp3,.wav,.m4a,.ogg,.flac,.aac" 
                                               class="glass rounded-lg px-3 py-2 w-full file:mr-3 file:py-1 file:px-3 file:rounded file:border-0 file:bg-purple-600 file:text-white hover:file:bg-purple-700">
                                        <p class="text-xs text-gray-500 mt-1">Supported: MP3, WAV, M4A, OGG, FLAC, AAC (Max 50MB)</p>
                                    </div>
                                    <div>
                                        <label class="block text-sm font-medium mb-2">Title</label>
                                        <input type="text" id="audio-title" name="title" required 
                                               class="glass rounded-lg px-3 py-2 w-full" placeholder="Song title">
                                    </div>
                                </div>
                                
                                <div>
                                    <label class="block text-sm font-medium mb-2">Artist (Optional)</label>
                                    <input type="text" id="audio-artist" name="artist" 
                                           class="glass rounded-lg px-3 py-2 w-full" placeholder="Artist name">
                                </div>
                                
                                <div class="flex items-center space-x-4">
                                    <button type="submit" class="px-6 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition">
                                        <i class="fas fa-upload mr-2"></i>Upload Audio
                                    </button>
                                    <div id="upload-progress" class="hidden">
                                        <div class="flex items-center space-x-2">
                                            <div class="w-4 h-4 border-2 border-purple-600 border-t-transparent rounded-full animate-spin"></div>
                                            <span class="text-sm">Uploading...</span>
                                        </div>
                                    </div>
                                    <span id="upload-result" class="text-sm hidden"></span>
                                </div>
                            </form>
                            
                            <!-- Custom Audio List -->
                            <div class="mt-6">
                                <h3 class="font-semibold mb-3">Your Audio Files</h3>
                                <div id="custom-audio-list" class="space-y-2">
                                    <div class="text-center text-gray-400 py-4">
                                        <i class="fas fa-music text-2xl mb-2 opacity-50"></i>
                                        <p>No custom audio files uploaded yet</p>
                                    </div>
                                </div>
                            </div>
                        </div>
                    </div>
                    
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <h2 class="text-lg lg:text-xl font-bold mb-4">Platform Integrations</h2>
                        <div class="space-y-4">
                            <div class="p-4 glass rounded-lg">
                                <div class="flex items-center justify-between">
                                    <div class="flex items-center space-x-3">
                                        <i class="fab fa-spotify text-green-500 text-2xl"></i>
                                        <div>
                                            <h3 class="font-semibold">Spotify Integration</h3>
                                            <p class="text-sm text-gray-400">
                                                {f'Connected' if user.get('spotify_connected') else 'Connect your Spotify account to control playback'}
                                            </p>
                                            {f'''<p id="spotify-web-player-status" class="text-xs text-yellow-400 mt-1">
                                                <i class="fas fa-circle-notch fa-spin mr-1"></i>Initializing web player...
                                            </p>''' if user.get('spotify_connected') else ''}
                                        </div>
                                    </div>
                                    {f'''
                                    <div class="flex gap-2">
                                        <button onclick="retrySpotifyConnection()" class="px-3 py-2 bg-green-600 hover:bg-green-700 rounded-lg transition text-sm">
                                            <i class="fas fa-refresh mr-1"></i>Retry Web Player
                                        </button>
                                        <button onclick="disconnectSpotify()" class="px-3 py-2 bg-red-600 hover:bg-red-700 rounded-lg transition text-sm">
                                            <i class="fas fa-unlink mr-1"></i>Disconnect
                                        </button>
                                    </div>
                                    ''' if user.get('spotify_connected') else f'''
                                    <a href="/auth/spotify/login" class="px-4 py-2 bg-green-600 hover:bg-green-700 rounded-lg transition inline-block">
                                        <i class="fas fa-link mr-2"></i>Connect Spotify
                                    </a>
                                    '''}
                                </div>
                                {f'''
                                <div class="mt-4 pt-4 border-t border-gray-700">
                                    <div class="flex items-center space-x-2 text-sm text-green-400">
                                        <i class="fas fa-check-circle"></i>
                                        <span>Spotify account connected successfully</span>
                                    </div>
                                </div>
                                ''' if user.get('spotify_connected') else ''}
                            </div>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Analytics Tab -->
            <div id="tab-analytics" class="tab-content hidden">
                <div class="space-y-6">
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <div class="flex flex-col sm:flex-row sm:items-center justify-between mb-4 lg:mb-6 space-y-2 sm:space-y-0">
                            <h2 class="text-lg lg:text-xl font-bold">Revenue Overview</h2>
                            <select class="glass rounded-lg px-3 py-2 text-sm w-full sm:w-auto">
                                <option>Last 7 days</option>
                                <option>Last 30 days</option>
                                <option>Last 90 days</option>
                            </select>
                        </div>
                        <div class="overflow-x-auto">
                            <canvas id="revenueChart" height="300" class="min-w-full"></canvas>
                        </div>
                    </div>
                    
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <h2 class="text-lg lg:text-xl font-bold mb-4 lg:mb-6">Recent Tips</h2>
                        <div class="space-y-3">
                            {f'''{''.join([f"""
                            <div class="flex items-center justify-between py-3 border-b border-gray-800 last:border-b-0">
                                <div>
                                    <div class="font-medium text-sm">{tip['submitter']}</div>
                                    <div class="text-xs text-gray-400 truncate max-w-[150px]">{tip['track']}</div>
                                </div>
                                <div class="text-right">
                                    <div class="font-semibold text-green-500">${tip['amount'] / 100:.2f}</div>
                                    <div class="text-xs text-gray-500">{tip['date'][:10] if tip['date'] else 'Today'}</div>
                                </div>
                            </div>
                            """ for tip in recent_tips[:5]])}''' if recent_tips else '<p class="text-gray-400 text-center py-8">No recent tips</p>'}
                        </div>
                    </div>
                </div>
            </div>

            <!-- Overlay Tab -->
            <div id="tab-overlay" class="tab-content hidden">
                <div class="glass rounded-xl p-4 lg:p-6">
                    <h2 class="text-lg lg:text-xl font-bold mb-4">Stream Overlay</h2>
                    <div class="space-y-4">
                        <div>
                            <label class="block text-sm font-medium mb-2">OBS Browser Source URL</label>
                            <div class="flex space-x-2">
                                <input id="overlay-url" type="text" readonly value="{BASE_URL}/overlay/{user['username']}" 
                                       class="glass rounded-lg px-3 py-2 flex-1 text-gray-300">
                                <button id="copy-overlay-url-button" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition">
                                    Copy
                                </button>
                            </div>
                        </div>
                        
                        <div class="flex space-x-4">
                            <a href="/overlay/{user['username']}" target="_blank" 
                               class="px-4 py-2 glass hover:bg-white/10 rounded-lg transition">
                                <i class="fas fa-external-link-alt mr-2"></i>Preview Overlay
                            </a>
                            <button id="show-qr-button"
                                    class="px-4 py-2 glass hover:bg-white/10 rounded-lg transition">
                                <i class="fas fa-qrcode mr-2"></i>Show QR Code
                            </button>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Payouts Tab -->
            <div id="tab-payouts" class="tab-content hidden">
                <div class="space-y-6">
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <div class="flex items-center justify-between mb-4">
                            <h2 class="text-lg lg:text-xl font-bold">Balance & Payouts</h2>
                            <div class="flex items-center gap-4">
                                <span id="sync-status" class="text-xs text-gray-500 hidden">
                                    <i class="fas fa-check-circle text-green-500 mr-1"></i>Auto-synced
                                </span>
                                <button onclick="syncBalance()" class="text-sm text-purple-400 hover:text-purple-300 transition">
                                    <i class="fas fa-sync mr-1"></i>Sync Balance
                                </button>
                            </div>
                        </div>
                        <div class="grid grid-cols-1 md:grid-cols-2 gap-6">
                            <div class="glass rounded-lg p-4">
                                <h3 class="font-semibold mb-2">Available Balance</h3>
                                <div id="available-balance" class="text-3xl font-bold text-green-400">${(user.get('balance_cents', 0) / 100):.2f}</div>
                                <p class="text-sm text-gray-400 mt-1">Ready for withdrawal</p>
                            </div>
                            <div class="glass rounded-lg p-4">
                                <h3 class="font-semibold mb-2">Total Earnings</h3>
                                <div id="total-earnings" class="text-3xl font-bold text-purple-400">${(user.get('total_earned_cents', 0) / 100):.2f}</div>
                                <p class="text-sm text-gray-400 mt-1">All time earnings</p>
                            </div>
                        </div>
                        
                        <div class="mt-6">
                            <button id="request-payout-button" onclick="requestPayout()"
                                    class="px-6 py-2 bg-green-600 hover:bg-green-700 rounded-lg transition">
                                Request Withdrawal
                            </button>
                        </div>
                    </div>
                    
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <h2 class="text-lg lg:text-xl font-bold mb-4">Transaction History</h2>
                        <div class="space-y-3">
                            <div class="text-gray-400 text-center py-8">
                                <i class="fas fa-receipt text-4xl mb-3 opacity-50"></i>
                                <p>No transactions yet</p>
                            </div>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Profile Tab -->
            <div id="tab-profile" class="tab-content hidden">
                <div class="space-y-6">
                    <div class="glass rounded-xl p-4 lg:p-6">
                        <h2 class="text-lg lg:text-xl font-bold mb-4">Profile Settings</h2>
                        
                        <!-- Avatar & Banner Section -->
                        <div class="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-6">
                            <div>
                                <label class="block text-sm font-medium mb-3">Profile Picture</label>
                                <div class="flex items-center space-x-4">
                                    <div class="relative">
                                        <img id="profileAvatarPreview" 
                                             src="{user.get('avatar_url') or f"https://api.dicebear.com/7.x/avataaars/svg?seed={user['username']}"}" 
                                             alt="Profile Picture" 
                                             class="w-20 h-20 rounded-full object-cover ring-2 ring-purple-500">
                                        <button id="changeAvatarBtn" 
                                                class="absolute -bottom-1 -right-1 w-6 h-6 bg-purple-600 rounded-full flex items-center justify-center hover:bg-purple-700 transition">
                                            <i class="fas fa-camera text-xs text-white"></i>
                                        </button>
                                    </div>
                                    <div>
                                        <button id="uploadAvatarBtn" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition text-sm">
                                            Upload New
                                        </button>
                                        <button id="removeAvatarBtn" class="px-4 py-2 glass hover:bg-white/10 rounded-lg transition text-sm ml-2">
                                            Remove
                                        </button>
                                    </div>
                                </div>
                                <input type="file" id="avatarUpload" accept="image/*" class="hidden">
                            </div>
                            
                            <div>
                                <label class="block text-sm font-medium mb-3">Banner Image</label>
                                <div class="space-y-3">
                                    <div class="relative">
                                        <div id="bannerPreview" class="w-full h-24 bg-gradient-to-r from-purple-600 to-pink-600 rounded-lg flex items-center justify-center overflow-hidden">
                                            {f'<img src="{user.get("banner_url")}" alt="Banner" class="w-full h-full object-cover">' if user.get('banner_url') else '<span class="text-white text-sm">No banner set</span>'}
                                        </div>
                                        <button id="changeBannerBtn" 
                                                class="absolute top-2 right-2 w-8 h-8 bg-black/50 rounded-full flex items-center justify-center hover:bg-black/70 transition">
                                            <i class="fas fa-camera text-xs text-white"></i>
                                        </button>
                                    </div>
                                    <div class="flex space-x-2">
                                        <button id="uploadBannerBtn" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition text-sm">
                                            Upload Banner
                                        </button>
                                        <button id="removeBannerBtn" class="px-4 py-2 glass hover:bg-white/10 rounded-lg transition text-sm">
                                            Remove
                                        </button>
                                    </div>
                                </div>
                                <input type="file" id="bannerUpload" accept="image/*" class="hidden">
                            </div>
                        </div>
                        
                        <!-- Profile Information -->
                        <div class="grid grid-cols-1 md:grid-cols-2 gap-6 mb-6">
                            <div>
                                <label class="block text-sm font-medium mb-2">Display Name</label>
                                <input type="text" id="profileDisplayName" value="{user['display_name']}" 
                                       class="w-full glass rounded-lg px-3 py-2" maxlength="100">
                            </div>
                            <div>
                                <label class="block text-sm font-medium mb-2">Username</label>
                                <input type="text" value="{user['username']}" 
                                       class="w-full glass rounded-lg px-3 py-2 text-gray-400" readonly>
                            </div>
                        </div>
                        
                        <div class="mb-6">
                            <label class="block text-sm font-medium mb-2">Bio</label>
                            <textarea id="profileBio" rows="3" 
                                      class="w-full glass rounded-lg px-3 py-2" 
                                      maxlength="500" 
                                      placeholder="Tell viewers about yourself...">{user.get('bio', '')}</textarea>
                            <div class="text-xs text-gray-400 mt-1">
                                <span id="bioCharCount">{len(user.get('bio', ''))}</span>/500 characters
                            </div>
                        </div>
                        
                        <!-- Social Links -->
                        <div class="grid grid-cols-1 md:grid-cols-2 gap-6 mb-6">
                            <div>
                                <label class="block text-sm font-medium mb-2">Twitch Username</label>
                                <input type="text" id="profileTwitch" value="{user.get('twitch_username', '')}" 
                                       class="w-full glass rounded-lg px-3 py-2" placeholder="twitchusername">
                            </div>
                            <div>
                                <label class="block text-sm font-medium mb-2">YouTube Channel</label>
                                <input type="text" id="profileYoutube" value="{user.get('youtube_username', '')}" 
                                       class="w-full glass rounded-lg px-3 py-2" placeholder="@channelname">
                            </div>
                            <div>
                                <label class="block text-sm font-medium mb-2">TikTok Username</label>
                                <input type="text" id="profileTiktok" value="{user.get('tiktok_username', '')}" 
                                       class="w-full glass rounded-lg px-3 py-2" placeholder="@username">
                            </div>
                            <div>
                                <label class="block text-sm font-medium mb-2">Stream URL</label>
                                <input type="url" id="profileStreamUrl" value="{user.get('stream_url', '')}" 
                                       class="w-full glass rounded-lg px-3 py-2" placeholder="https://...">
                            </div>
                        </div>
                        
                        <div class="mb-6">
                            <label class="block text-sm font-medium mb-2">Favorite Songs</label>
                            <textarea id="profileFavoriteSongs" rows="2" 
                                      class="w-full glass rounded-lg px-3 py-2" 
                                      placeholder="List your favorite songs...">{user.get('favorite_songs', '')}</textarea>
                        </div>
                        
                        <div class="flex justify-between">
                            <button id="resetProfileBtn" class="px-6 py-2 glass hover:bg-white/10 rounded-lg transition">
                                Reset Changes
                            </button>
                            <button id="saveProfileBtn" class="px-6 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition">
                                Save Profile
                            </button>
                        </div>
                    </div>
                </div>
            </div>
        </div>
    </main>
    
    <!-- Persistent Player Bar -->
    <div id="dashboard-player-bar" class="hidden fixed bottom-0 left-0 right-0 bg-black/95 backdrop-blur-sm border-t border-gray-800 z-50">
        <div class="max-w-7xl mx-auto px-4 py-3">
            <div class="flex items-center gap-4">
                <!-- Song Info -->
                <div class="flex items-center gap-3 min-w-0 flex-1 max-w-xs">
                    <div id="player-bar-platform-icon" class="w-10 h-10 rounded-lg bg-gray-800 flex items-center justify-center flex-shrink-0">
                        <i class="fas fa-music text-gray-400"></i>
                    </div>
                    <div class="min-w-0 flex-1">
                        <div id="player-bar-track-name" class="font-medium text-base truncate text-white">No track playing</div>
                        <div id="player-bar-artist-name" class="text-sm text-gray-300 truncate">-</div>
                    </div>
                </div>
                
                <!-- Player Controls -->
                <div class="flex items-center gap-4">
                    <button onclick="seekPlayer(-10)" class="p-2 hover:bg-white/10 rounded-lg transition" title="Rewind 10s">
                        <i class="fas fa-backward text-gray-300"></i>
                    </button>
                    <button id="player-bar-play-btn" onclick="togglePlayerBarPlayback()" class="p-3 bg-purple-600 hover:bg-purple-700 rounded-full transition" title="Play/Pause">
                        <i class="fas fa-play text-white"></i>
                    </button>
                    <button onclick="seekPlayer(10)" class="p-2 hover:bg-white/10 rounded-lg transition" title="Forward 10s">
                        <i class="fas fa-forward text-gray-300"></i>
                    </button>
                </div>
                
                <!-- Progress Section -->
                <div class="flex-1 mx-4 min-w-0 max-w-md">
                    <div class="flex items-center gap-2">
                        <span id="player-bar-current-time" class="text-xs text-gray-400 min-w-[35px]">0:00</span>
                        <div class="flex-1">
                            <input type="range" id="player-bar-progress" min="0" max="100" value="0" 
                                   class="w-full h-2 bg-gray-700 rounded-lg appearance-none cursor-pointer slider"
                                   oninput="onPlayerBarSeek(this.value)">
                        </div>
                        <span id="player-bar-duration" class="text-xs text-gray-400 min-w-[35px]">0:00</span>
                    </div>
                </div>
                
                <!-- Volume and Actions -->
                <div class="flex items-center gap-4">
                    <!-- Volume Control -->
                    <div class="flex items-center gap-2">
                        <button onclick="togglePlayerBarMute()" class="p-2 hover:bg-white/10 rounded-lg transition">
                            <i id="player-bar-volume-icon" class="fas fa-volume-up text-gray-300"></i>
                        </button>
                        <input type="range" id="player-bar-volume" min="0" max="100" value="50" 
                               class="w-20 h-2 bg-gray-700 rounded-lg appearance-none cursor-pointer slider"
                               oninput="setPlayerBarVolume(this.value)">
                    </div>
                    
                    <!-- Mark as Played Button -->
                    <button id="mark-played-btn" onclick="markCurrentSongAsPlayed()" class="px-3 py-2 bg-gray-700 hover:bg-gray-600 rounded-lg transition text-xs">
                        <i class="fas fa-check mr-1"></i>Mark Played
                    </button>
                    
                    <!-- Close Button -->
                    <button onclick="hidePlayerBar()" class="p-2 hover:bg-white/10 rounded-lg transition">
                        <i class="fas fa-times text-gray-400"></i>
                    </button>
                </div>
            </div>
        </div>
    </div>
    
    <!-- QR Code Modal -->
    <div id="qrModal" class="hidden fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4 modal">
        <div class="glass rounded-xl p-8 max-w-md w-full modal-content">
            <div class="flex items-center justify-between mb-6">
                <h3 class="text-xl font-bold">QR Code for Song Requests</h3>
                <button id="closeQrModal" class="text-gray-400 hover:text-white transition">
                    <i class="fas fa-times text-xl"></i>
                </button>
            </div>
            
            <div class="text-center">
                <div id="qrCodeContainer" class="mb-4">
                    <div class="w-64 h-64 bg-white rounded-lg flex items-center justify-center mx-auto">
                        <div id="qrCodeLoading" class="text-gray-500">
                            <i class="fas fa-spinner fa-spin text-2xl"></i>
                            <p class="mt-2">Loading QR Code...</p>
                        </div>
                        <img id="qrCodeImage" class="hidden w-full h-full object-contain rounded-lg" alt="QR Code">
                    </div>
                </div>
                
                <p class="text-gray-400 text-sm mb-4">
                    Viewers can scan this QR code to quickly access your song request page
                </p>
                
                <div class="space-y-3">
                    <input id="qrPageUrl" type="text" readonly 
                           value="{BASE_URL}/{user['username']}" 
                           class="w-full glass rounded-lg px-3 py-2 text-center text-sm text-gray-300">
                    <button id="copyQrUrl" class="w-full px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition">
                        <i class="fas fa-copy mr-2"></i>Copy Link
                    </button>
                </div>
            </div>
        </div>
    </div>
    
    <script>
    const USER_ID = "{user['id']}";
    const STREAMER_USERNAME = "{user['username']}";
    const AUTO_SYNCED = {str(user.get('auto_synced', False)).lower()};
    const SPOTIFY_ACCESS_TOKEN = "{user.get('spotify_access_token', '') if user.get('spotify_connected') else ''}";
    console.log('Spotify token available:', SPOTIFY_ACCESS_TOKEN ? 'Yes' : 'No');
    console.log('Spotify connected:', {str(user.get('spotify_connected', False)).lower()});

    // Global payout functions
    async function requestPayout() {{
        const availableBalance = parseFloat(document.getElementById('available-balance').textContent.replace('$', ''));
        
        if (availableBalance < 25) {{
            showNotification('Insufficient Balance', 'Minimum withdrawal amount is $25.00', 'error');
            return;
        }}
        
        const modal = document.createElement('div');
        modal.className = 'fixed inset-0 bg-black bg-opacity-50 flex items-center justify-center z-50';
        modal.innerHTML = 
            '<div class="bg-gray-800 rounded-xl p-6 w-full max-w-md mx-4">' +
                '<h3 class="text-xl font-bold mb-4">Request Withdrawal</h3>' +
                '<div class="space-y-4">' +
                    '<div>' +
                        '<label class="block text-sm font-medium mb-2">Amount (USD)</label>' +
                        '<input type="number" id="withdrawAmount" min="25" max="' + availableBalance + '" step="0.01" ' +
                               'class="w-full p-3 bg-gray-700 rounded-lg border border-gray-600 focus:border-purple-500 focus:ring-1 focus:ring-purple-500" ' +
                               'placeholder="Enter amount">' +
                        '<p class="text-sm text-gray-400 mt-1">Available: $' + availableBalance.toFixed(2) + '</p>' +
                    '</div>' +
                    '<div>' +
                        '<label class="block text-sm font-medium mb-2">Payment Platform</label>' +
                        '<select id="withdrawPlatform" class="w-full p-3 bg-gray-700 rounded-lg border border-gray-600 focus:border-purple-500">' +
                            '<option value="paypal">PayPal</option>' +
                            '<option value="cashapp">Cash App</option>' +
                            '<option value="applepay">Apple Pay</option>' +
                            '<option value="venmo">Venmo</option>' +
                            '<option value="zelle">Zelle</option>' +
                            '<option value="crypto">Cryptocurrency</option>' +
                        '</select>' +
                    '</div>' +
                    '<div>' +
                        '<label class="block text-sm font-medium mb-2">Account/Address</label>' +
                        '<input type="text" id="withdrawIdentifier" ' +
                               'class="w-full p-3 bg-gray-700 rounded-lg border border-gray-600 focus:border-purple-500 focus:ring-1 focus:ring-purple-500" ' +
                               'placeholder="Enter email/username/address">' +
                    '</div>' +
                    '<div class="flex gap-3 pt-4">' +
                        '<button onclick="closeWithdrawModal()" class="flex-1 px-4 py-2 bg-gray-600 hover:bg-gray-700 rounded-lg transition">' +
                            'Cancel' +
                        '</button>' +
                        '<button onclick="submitWithdrawal()" class="flex-1 px-4 py-2 bg-green-600 hover:bg-green-700 rounded-lg transition">' +
                            'Submit Request' +
                        '</button>' +
                    '</div>' +
                '</div>' +
            '</div>';
        
        document.body.appendChild(modal);
    }}
    
    function closeWithdrawModal() {{
        const modal = document.querySelector('.fixed.inset-0');
        if (modal) {{
            modal.remove();
        }}
    }}
    
    async function submitWithdrawal() {{
        const amount = parseFloat(document.getElementById('withdrawAmount').value);
        const platform = document.getElementById('withdrawPlatform').value;
        const identifier = document.getElementById('withdrawIdentifier').value.trim();
        
        if (!amount || amount < 25) {{
            showNotification('Invalid Amount', 'Minimum withdrawal amount is $25.00', 'error');
            return;
        }}
        
        if (!identifier) {{
            showNotification('Missing Information', 'Please enter your account details', 'error');
            return;
        }}
        
        if (identifier.length < 3) {{
            showNotification('Invalid Account Details', 'Account details must be at least 3 characters long', 'error');
            return;
        }}
        
        if (identifier.length > 255) {{
            showNotification('Invalid Account Details', 'Account details must be 255 characters or less', 'error');
            return;
        }}
        
        const availableBalance = parseFloat(document.getElementById('available-balance').textContent.replace('$', ''));
        if (amount > availableBalance) {{
            showNotification('Insufficient Funds', 'Amount exceeds available balance', 'error');
            return;
        }}
        
        try {{
            const requestData = {{
                amount_cents: Math.round(amount * 100),
                platform: platform,
                platform_identifier: identifier
            }};
            
            console.log('Submitting withdrawal request:', requestData);
            
            const response = await fetch('/api/withdraw', {{
                method: 'POST',
                headers: {{
                    'Content-Type': 'application/json'
                }},
                credentials: 'include',
                body: JSON.stringify(requestData)
            }});
            
            if (response.ok) {{
                const data = await response.json();
                closeWithdrawModal();
                showNotification('Withdrawal Requested', 'Your withdrawal request has been submitted for review', 'success');
                
                // Update balance display
                const newBalance = availableBalance - amount;
                document.getElementById('available-balance').textContent = '$' + newBalance.toFixed(2);
            }} else {{
                let errorMessage = 'Failed to submit withdrawal request';
                let data = null;
                
                try {{
                    data = await response.json();
                    errorMessage = data.detail || errorMessage;
                }} catch (e) {{
                    // Response might not be JSON
                }}
                
                if (response.status === 401) {{
                    errorMessage = 'Session expired. Please refresh the page and try again.';
                }} else if (response.status === 403) {{
                    errorMessage = 'Only streamers can request withdrawals.';
                }} else if (response.status === 422) {{
                    if (data && data.detail) {{
                        errorMessage = data.detail;
                    }} else {{
                        errorMessage = 'Validation error: Please check that your withdrawal amount is at least $25.00 and your account details are valid.';
                    }}
                    console.error('Validation error response:', data);
                }} else if (response.status === 500) {{
                    errorMessage = 'Server error. Please try again in a few minutes.';
                }}
                
                showNotification('Request Failed', errorMessage, 'error');
            }}
        }} catch (error) {{
            console.error('Error submitting withdrawal:', error);
            showNotification('Error', 'Connection error while submitting request', 'error');
        }}
    }}

    function showNotification(title, message, type = 'info') {{
        const toast = document.createElement('div');
        toast.className = 'fixed top-4 right-4 z-50 glass rounded-lg p-4 max-w-sm transform transition-all duration-300 translate-x-full';
        const iconClass = type === 'error' ? 'fa-exclamation-triangle text-red-500' : type === 'success' ? 'fa-check-circle text-green-500' : 'fa-info-circle text-blue-500';
        toast.innerHTML = '<div class="flex items-center space-x-3"><i class="fas ' + iconClass + ' text-xl"></i><div><div class="font-semibold">' + title + '</div><div class="text-sm text-gray-400">' + message + '</div></div></div>';
        document.body.appendChild(toast);
        setTimeout(() => toast.classList.remove('translate-x-full'), 100);
        setTimeout(() => {{
            toast.classList.add('translate-x-full');
            setTimeout(() => document.body.removeChild(toast), 300);
        }}, 4000);
    }}

    document.addEventListener('DOMContentLoaded', function() {{
        let ws = null;
        let isLive = {str(user.get('is_live', False)).lower()};
        let saveTimeout;
        
        // Check URL parameters for Spotify connection status
        const urlParams = new URLSearchParams(window.location.search);
        if (urlParams.get('spotify_connected') === 'true') {{
            showNotification('Success', 'Spotify account connected successfully!', 'success');
            // Clean URL
            window.history.replaceState({{}}, document.title, window.location.pathname);
        }} else if (urlParams.get('spotify_error')) {{
            const error = urlParams.get('spotify_error');
            const message = error === 'access_denied' ? 
                'Spotify authorization was denied' : 
                'Failed to connect Spotify account';
            showNotification('Error', message, 'error');
            // Clean URL
            window.history.replaceState({{}}, document.title, window.location.pathname);
        }}
        
        // Show auto-sync status if balance was auto-synced
        if (AUTO_SYNCED) {{
            const syncStatus = document.getElementById('sync-status');
            if (syncStatus) {{
                syncStatus.classList.remove('hidden');
                // Hide after 5 seconds
                setTimeout(() => {{
                    syncStatus.classList.add('hidden');
                }}, 5000);
            }}
        }}
        
        if (typeof(Storage) !== "undefined") {{
            const savedLiveState = localStorage.getItem('isLive');
            if (savedLiveState !== null) {{
                isLive = savedLiveState === 'true';
            }}
        }}
        
        const sidebarItems = document.querySelectorAll('.sidebar-item');
        const tabContents = document.querySelectorAll('.tab-content');
        const mobileMenuButton = document.getElementById('mobileMenuBtn');
        const mobileBackdrop = document.getElementById('mobileBackdrop');
        const sidebar = document.getElementById('sidebar');
        const liveToggleButton = document.getElementById('live-toggle-button');
        const liveStatusDot = document.getElementById('live-status-dot');
        const liveStatusText = document.getElementById('live-status-text');
        const showQrButton = document.getElementById('show-qr-button');
        const qrModal = document.getElementById('qrModal');
        const closeQrModal = document.getElementById('closeQrModal');
        const qrCodeImage = document.getElementById('qrCodeImage');
        const qrCodeLoading = document.getElementById('qrCodeLoading');
        const copyQrUrl = document.getElementById('copyQrUrl');
        const qrPageUrl = document.getElementById('qrPageUrl');
        const logoutButtons = document.querySelectorAll('.fas.fa-sign-out-alt');
        
        const profileAvatarPreview = document.getElementById('profileAvatarPreview');
        const avatarUpload = document.getElementById('avatarUpload');
        const uploadAvatarBtn = document.getElementById('uploadAvatarBtn');
        const changeAvatarBtn = document.getElementById('changeAvatarBtn');
        const removeAvatarBtn = document.getElementById('removeAvatarBtn');
        const bannerPreview = document.getElementById('bannerPreview');
        const bannerUpload = document.getElementById('bannerUpload');
        const uploadBannerBtn = document.getElementById('uploadBannerBtn');
        const changeBannerBtn = document.getElementById('changeBannerBtn');
        const removeBannerBtn = document.getElementById('removeBannerBtn');
        const profileDisplayName = document.getElementById('profileDisplayName');
        const profileBio = document.getElementById('profileBio');
        const bioCharCount = document.getElementById('bioCharCount');
        const profileTwitch = document.getElementById('profileTwitch');
        const profileYoutube = document.getElementById('profileYoutube');
        const profileTiktok = document.getElementById('profileTiktok');
        const profileStreamUrl = document.getElementById('profileStreamUrl');
        const profileFavoriteSongs = document.getElementById('profileFavoriteSongs');
        const saveProfileBtn = document.getElementById('saveProfileBtn');
        const resetProfileBtn = document.getElementById('resetProfileBtn');
        
        updateLiveStatus(isLive);

        // Earnings blur toggle functionality
        const blurEarningsToggle = document.getElementById('blur-earnings-toggle');
        const blurEarningsIcon = document.getElementById('blur-earnings-icon');
        const earningsAmount = document.getElementById('earnings-amount');
        
        if (blurEarningsToggle && earningsAmount) {{
            // Load blur state from localStorage
            const isBlurred = localStorage.getItem('earningsBlurred') === 'true';
            if (isBlurred) {{
                earningsAmount.style.filter = 'blur(8px)';
                blurEarningsIcon.classList.remove('fa-eye');
                blurEarningsIcon.classList.add('fa-eye-slash');
            }}
            
            blurEarningsToggle.addEventListener('click', function() {{
                const currentlyBlurred = earningsAmount.style.filter === 'blur(8px)';
                if (currentlyBlurred) {{
                    earningsAmount.style.filter = 'none';
                    earningsAmount.style.transition = 'filter 0.3s ease';
                    blurEarningsIcon.classList.remove('fa-eye-slash');
                    blurEarningsIcon.classList.add('fa-eye');
                    localStorage.setItem('earningsBlurred', 'false');
                }} else {{
                    earningsAmount.style.filter = 'blur(8px)';
                    earningsAmount.style.transition = 'filter 0.3s ease';
                    blurEarningsIcon.classList.remove('fa-eye');
                    blurEarningsIcon.classList.add('fa-eye-slash');
                    localStorage.setItem('earningsBlurred', 'true');
                }}
            }});
        }}

        function showTab(tabName) {{
            tabContents.forEach(tab => tab.classList.add('hidden'));
            sidebarItems.forEach(item => item.classList.remove('active'));

            const targetTab = document.getElementById('tab-' + tabName);
            if (targetTab) {{
                targetTab.classList.remove('hidden');
            }}

            const sidebarItem = document.querySelector('[data-tab="' + tabName + '"]');
            if (sidebarItem) {{
                sidebarItem.classList.add('active');
            }}
            
            document.title = tabName.charAt(0).toUpperCase() + tabName.slice(1) + ' - streambeatz';

            if (tabName === 'analytics' && window.revenueChart) {{
                window.revenueChart.resize();
            }}
            
            if (tabName === 'played-songs') {{
                loadPlayedSongs();
            }}
        }}

        async function toggleLive() {{
            try {{
                const response = await fetch('/api/streamer/live', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify({{ is_live: !isLive }})
                }});
                
                const data = await response.json();

                if (response.ok) {{
                    isLive = data.is_live;
                    updateLiveStatus(isLive);
                    if (typeof(Storage) !== "undefined") {{
                        localStorage.setItem('isLive', isLive.toString());
                    }}
                    showNotification('Status Updated', isLive ? 'You are now live!' : 'You are now offline');
                }} else {{
                    showNotification('Error', data.detail || 'Failed to update live status', 'error');
                }}
            }} catch (error) {{
                console.error('Error toggling live status:', error);
                showNotification('Error', 'Connection error', 'error');
            }}
        }}

        function updateLiveStatus(liveStatus) {{
            if (liveStatus) {{
                liveStatusDot.className = 'w-2 h-2 rounded-full pulse-dot mr-2 bg-green-500';
                liveStatusText.textContent = 'Live';
                liveStatusText.className = 'text-sm text-green-500';
                liveToggleButton.textContent = 'Go Offline';
            }} else {{
                liveStatusDot.className = 'w-2 h-2 rounded-full mr-2 bg-gray-500';
                liveStatusText.textContent = 'Offline';
                liveStatusText.className = 'text-sm text-gray-500';
                liveToggleButton.textContent = 'Go Live';
            }}
        }}

        async function syncBalance() {{
            try {{
                const button = event.target;
                const originalHTML = button.innerHTML;
                button.innerHTML = '<i class="fas fa-spinner fa-spin mr-1"></i>Syncing...';
                button.disabled = true;

                const response = await fetch('/api/user/sync-balance', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }}
                }});

                const data = await response.json();

                if (response.ok) {{
                    // Update the displayed balances
                    document.getElementById('available-balance').textContent = '$' + (data.new_balance_cents / 100).toFixed(2);
                    document.getElementById('total-earnings').textContent = '$' + (data.new_total_earned_cents / 100).toFixed(2);
                    
                    // Update the earnings stat card if it exists
                    const earningsAmount = document.getElementById('earnings-amount');
                    if (earningsAmount) {{
                        earningsAmount.textContent = '$' + (data.new_total_earned_cents / 100).toFixed(2);
                    }}

                    // Show calculation method
                    const method = data.calculation_method === 'payments' ? 'from payment history' : 'from analytics';
                    const message = data.new_balance_cents !== data.old_balance_cents 
                        ? 'Balance updated ' + method + '. Available: $' + (data.new_balance_cents / 100).toFixed(2)
                        : 'Balance verified ' + method + '. No changes needed.';
                    
                    showNotification('Balance Synced', message, 'success');
                }} else if (response.status === 429) {{
                    showNotification('Rate Limited', data.detail || 'Please wait before syncing again', 'warning');
                }} else {{
                    showNotification('Error', data.detail || 'Failed to sync balance', 'error');
                }}

                // Restore button after delay
                setTimeout(() => {{
                    button.innerHTML = originalHTML;
                    button.disabled = false;
                }}, response.ok ? 2000 : 0);

            }} catch (error) {{
                console.error('Error syncing balance:', error);
                showNotification('Error', 'Connection error while syncing balance', 'error');
                
                // Restore button
                const button = event.target;
                button.innerHTML = '<i class="fas fa-sync mr-1"></i>Sync Balance';
                button.disabled = false;
            }}
        }}


        async function showQrModal() {{
            qrModal.classList.remove('hidden');
            qrCodeImage.classList.add('hidden');
            qrCodeLoading.classList.remove('hidden');
            
            try {{
                const response = await fetch(`/api/qr/${{STREAMER_USERNAME}}`);
                if (response.ok) {{
                    const blob = await response.blob();
                    const imageUrl = URL.createObjectURL(blob);
                    qrCodeImage.src = imageUrl;
                    qrCodeImage.classList.remove('hidden');
                    qrCodeLoading.classList.add('hidden');
                }} else {{
                    throw new Error('Failed to load QR code');
                }}
            }} catch (error) {{
                console.error('Error loading QR code:', error);
                qrCodeLoading.innerHTML = '<i class="fas fa-exclamation-triangle text-red-500 text-2xl"></i><p class="mt-2 text-red-500">Failed to load QR code</p>';
            }}
        }}

        function hideQrModal() {{
            qrModal.classList.add('hidden');
            if (qrCodeImage.src.startsWith('blob:')) {{
                URL.revokeObjectURL(qrCodeImage.src);
            }}
        }}

        async function copyQrUrlToClipboard() {{
            try {{
                await navigator.clipboard.writeText(qrPageUrl.value);
                copyQrUrl.innerHTML = '<i class="fas fa-check mr-2"></i>Copied!';
                copyQrUrl.classList.remove('bg-purple-600', 'hover:bg-purple-700');
                copyQrUrl.classList.add('bg-green-600');
                
                setTimeout(() => {{
                    copyQrUrl.innerHTML = '<i class="fas fa-copy mr-2"></i>Copy Link';
                    copyQrUrl.classList.remove('bg-green-600');
                    copyQrUrl.classList.add('bg-purple-600', 'hover:bg-purple-700');
                }}, 2000);
            }} catch (error) {{
                console.error('Error copying to clipboard:', error);
                showNotification('Error', 'Failed to copy to clipboard', 'error');
            }}
        }}

        async function logout() {{
            try {{
                const response = await fetch('/api/auth/logout', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }}
                }});
                
                if (response.ok) {{
                    localStorage.clear();
                    sessionStorage.clear();
                    window.location.href = '/';
                }} else {{
                    throw new Error('Logout failed');
                }}
            }} catch (error) {{
                console.error('Error during logout:', error);
                showNotification('Error', 'Failed to logout. Please try again.', 'error');
            }}
        }}

        window.disconnectSpotify = async function() {{
            if (!confirm('Are you sure you want to disconnect your Spotify account?')) {{
                return;
            }}
            
            try {{
                const response = await fetch('/api/spotify/disconnect', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    credentials: 'include'
                }});
                
                const data = await response.json();
                
                if (data.ok) {{
                    showNotification('Success', 'Spotify account disconnected', 'success');
                    setTimeout(() => {{
                        window.location.reload();
                    }}, 1500);
                }} else {{
                    throw new Error(data.message || 'Failed to disconnect Spotify');
                }}
            }} catch (error) {{
                console.error('Error disconnecting Spotify:', error);
                showNotification('Error', error.message, 'error');
            }}
        }};

        function compressImage(file, maxWidth, maxHeight, quality = 0.8) {{
            return new Promise((resolve) => {{
                const canvas = document.createElement('canvas');
                const ctx = canvas.getContext('2d');
                const img = new Image();
                
                img.onload = function() {{
                    let {{ width, height }} = img;
                    if (width > height) {{
                        if (width > maxWidth) {{
                            height = (height * maxWidth) / width;
                            width = maxWidth;
                        }}
                    }} else {{
                        if (height > maxHeight) {{
                            width = (width * maxHeight) / height;
                            height = maxHeight;
                        }}
                    }}
                    canvas.width = width;
                    canvas.height = height;
                    ctx.drawImage(img, 0, 0, width, height);
                    canvas.toBlob(resolve, 'image/jpeg', quality);
                }};
                
                img.src = URL.createObjectURL(file);
            }});
        }}
        
        function handleImageUpload(input, preview, isAvatar = true) {{
            const file = input.files[0];
            if (!file) return;
            if (!file.type.startsWith('image/')) {{
                showNotification('Error', 'Please select a valid image file', 'error');
                return;
            }}
            if (file.size > 10 * 1024 * 1024) {{
                showNotification('Error', 'Image must be smaller than 10MB', 'error');
                return;
            }}
            
            const maxSize = isAvatar ? 300 : 800;
            compressImage(file, maxSize, maxSize, 0.85).then(compressedFile => {{
                const reader = new FileReader();
                reader.onload = function(e) {{
                    if (isAvatar) {{
                        preview.src = e.target.result;
                    }} else {{
                        preview.innerHTML = `<img src="${{e.target.result}}" alt="Banner" class="w-full h-full object-cover">`;
                    }}
                }};
                reader.readAsDataURL(compressedFile);
                const dataTransfer = new DataTransfer();
                dataTransfer.items.add(compressedFile);
                input.files = dataTransfer.files;
            }});
        }}

        function resetProfile() {{
            profileDisplayName.value = '{user['display_name']}';
            profileBio.value = '{user.get('bio', '')}';
            profileTwitch.value = '{user.get('twitch_username', '')}';
            profileYoutube.value = '{user.get('youtube_username', '')}';
            profileTiktok.value = '{user.get('tiktok_username', '')}';
            profileStreamUrl.value = '{user.get('stream_url', '')}';
            profileFavoriteSongs.value = '{user.get('favorite_songs', '')}';
            
            profileAvatarPreview.src = '{user.get('avatar_url') or f"https://api.dicebear.com/7.x/avataaars/svg?seed={user['username']}"}';
            bannerPreview.innerHTML = '{f'<img src="{user.get("banner_url")}" alt="Banner" class="w-full h-full object-cover">' if user.get('banner_url') else '<span class="text-white text-sm">No banner set</span>'}';
            
            updateBioCount();
            showNotification('Success', 'Profile reset to original values');
        }}

        function updateBioCount() {{
            if (bioCharCount && profileBio) {{
                bioCharCount.textContent = profileBio.value.length;
            }}
        }}

        async function saveProfile() {{
            try {{
                const formData = new FormData();
                formData.append('display_name', profileDisplayName.value);
                formData.append('bio', profileBio.value);
                formData.append('twitch_username', profileTwitch.value);
                formData.append('youtube_username', profileYoutube.value);
                formData.append('tiktok_username', profileTiktok.value);
                formData.append('stream_url', profileStreamUrl.value);
                formData.append('favorite_songs', profileFavoriteSongs.value);
                
                if (avatarUpload.files[0]) {{
                    formData.append('avatar', avatarUpload.files[0]);
                }}
                if (bannerUpload.files[0]) {{
                    formData.append('banner', bannerUpload.files[0]);
                }}
                
                saveProfileBtn.disabled = true;
                saveProfileBtn.innerHTML = '<i class="fas fa-spinner fa-spin mr-2"></i>Saving...';
                
                const response = await fetch('/api/profile', {{
                    method: 'POST',
                    credentials: 'include',
                    body: formData
                }});
                
                const data = await response.json();
                
                if (response.ok) {{
                    showNotification('Success', 'Profile updated successfully!');
                    const sidebarAvatar = document.querySelector('.sidebar img');
                    if (sidebarAvatar && profileAvatarPreview.src) {{
                        sidebarAvatar.src = profileAvatarPreview.src;
                    }}
                }} else {{
                    throw new Error(data.detail || 'Failed to update profile');
                }}
            }} catch (error) {{
                console.error('Error saving profile:', error);
                showNotification('Error', error.message, 'error');
            }} finally {{
                saveProfileBtn.disabled = false;
                saveProfileBtn.innerHTML = 'Save Profile';
            }}
        }}


        const ctx = document.getElementById('revenueChart').getContext('2d');
        window.revenueChart = new Chart(ctx, {{
            type: 'line',
            data: {{
                labels: {json.dumps([d['date'][:10] for d in analytics_data['daily'][:7][::-1]])},
                datasets: [{{
                    label: 'Revenue',
                    data: {json.dumps([d['revenue'] / 100 for d in analytics_data['daily'][:7][::-1]])},
                    borderColor: '#8b5cf6',
                    backgroundColor: 'rgba(139, 92, 246, 0.1)',
                    tension: 0.4,
                    fill: true
                }}]
            }},
            options: {{
                responsive: true,
                maintainAspectRatio: false,
                plugins: {{ legend: {{ display: false }} }},
                scales: {{
                    x: {{ grid: {{ color: 'rgba(255, 255, 255, 0.1)' }}, ticks: {{ color: '#9ca3af' }} }},
                    y: {{
                        grid: {{ color: 'rgba(255, 255, 255, 0.1)' }},
                        ticks: {{
                            color: '#9ca3af',
                            callback: function(value) {{ return '$' + value; }}
                        }}
                    }}
                }}
            }}
        }});
        
        function connectWebSocket() {{
            const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
            ws = new WebSocket(`${{protocol}}//${{window.location.host}}/ws/streamer/${{USER_ID}}`);
            
            ws.onopen = () => {{
                console.log('WebSocket connected');
                refreshQueue();
            }};
            
            ws.onmessage = (event) => {{
                const data = JSON.parse(event.data);
                if (data.type === 'queue_update' || data.type === 'new_request' || data.type === 'request_played' || data.type === 'request_skipped' || data.type === 'request_deleted') {{
                    refreshQueue();
                }} else if (data.type === 'playback_update') {{
                    updatePlaybackProgress(data.request_id, data.progress_ms, data.duration_ms);
                }} else if (data.type === 'request_playing' && data.auto_play_youtube && data.youtube_video_id) {{
                    // Automatically play YouTube video when Spotify track is played
                    console.log('Auto-playing YouTube for Spotify track:', data.youtube_video_id);
                    window.currentPlayingRequestId = data.request_id;
                    
                    // Play the YouTube video
                    playYouTubeTrack(data.youtube_video_id);
                    
                    // Show notification
                    showNotification('🎵 Auto-Play', 'Playing Spotify track via YouTube', 'success');
                }}
            }};
            
            ws.onclose = () => {{
                console.log('WebSocket disconnected, reconnecting...');
                setTimeout(connectWebSocket, 3000);
            }};
            
            ws.onerror = (error) => {{
                console.error('WebSocket error:', error);
            }};
        }}
        
        async function refreshQueue() {{
            try {{
                const response = await fetch(`/api/queue/${{STREAMER_USERNAME}}`);
                const data = await response.json();
                
                if (response.ok && data.queue) {{
                    updateQueueDisplay(data.queue);
                }}
            }} catch (error) {{
                console.error('Error refreshing queue:', error);
            }}
        }}
        
        function updatePlaybackProgress(requestId, progressMs, durationMs) {{
            const progressBar = document.querySelector(`[data-request-id="${{requestId}}"] .progress-bar`);
            const progressTime = document.querySelector(`[data-request-id="${{requestId}}"] .progress-time`);
            const durationTime = document.querySelector(`[data-request-id="${{requestId}}"] .duration-time`);
            
            if (progressBar) {{
                const percent = (progressMs / durationMs) * 100;
                progressBar.style.width = `${{percent}}%`;
            }}
            
            if (progressTime) {{
                progressTime.textContent = formatTime(progressMs);
            }}
            
            if (durationTime) {{
                durationTime.textContent = formatTime(durationMs);
            }}
        }}
        
        function updateQueueDisplay(queue) {{
            const freeRequests = queue.filter(r => !r.is_paid);
            const paidRequests = queue.filter(r => r.is_paid);
            
            document.getElementById('home-free-count').textContent = `${{freeRequests.length}} songs`;
            document.getElementById('home-paid-count').textContent = `${{paidRequests.length}} songs`;
            
            const freeListEl = document.getElementById('freeRequestsList');
            if (freeRequests.length === 0) {{
                freeListEl.innerHTML = `<div class="text-gray-400 text-center py-8"><i class="fas fa-music text-4xl mb-3 opacity-50"></i><p>No free requests</p></div>`;
            }} else {{
                freeListEl.innerHTML = freeRequests.slice(0, 10).map(song => createRequestElement(song)).join('');
            }}
            
            const paidListEl = document.getElementById('paidRequestsList');
            if (paidRequests.length === 0) {{
                paidListEl.innerHTML = `<div class="text-gray-400 text-center py-8"><i class="fas fa-dollar-sign text-4xl mb-3 opacity-50"></i><p>No paid requests</p></div>`;
            }} else {{
                paidListEl.innerHTML = paidRequests.slice(0, 10).map(song => createRequestElement(song)).join('');
            }}
            
            const fullQueueEl = document.getElementById('fullQueueList');
            if (fullQueueEl) {{
                if (queue.length === 0) {{
                    fullQueueEl.innerHTML = `<div class="text-gray-400 text-center py-8"><i class="fas fa-music text-4xl mb-3 opacity-50"></i><p>No songs in queue</p></div>`;
                }} else {{
                    fullQueueEl.innerHTML = queue.map((song, index) => createFullRequestElement(song, index)).join('');
                }}
            }}
        }}

        function formatTime(milliseconds) {{
            const totalSeconds = Math.floor(milliseconds / 1000);
            const hours = Math.floor(totalSeconds / 3600);
            const minutes = Math.floor((totalSeconds % 3600) / 60);
            const seconds = totalSeconds % 60;
            
            if (hours > 0) {{
                return `${{hours}}:${{minutes.toString().padStart(2, '0')}}:${{seconds.toString().padStart(2, '0')}}`;
            }} else {{
                return `${{minutes}}:${{seconds.toString().padStart(2, '0')}}`;
            }}
        }}
        
        function createRequestElement(song) {{
            const isPlaying = song.status === 'playing';
            const progressPercent = isPlaying && song.progress_ms && song.duration_ms ? 
                (song.progress_ms / song.duration_ms) * 100 : 0;
            
            return `
                <div class="glass rounded-lg p-3 flex flex-col gap-2 hover:bg-white/5 transition ${{isPlaying ? 'ring-2 ring-green-500/50' : ''}}" data-request-id="${{song.id}}">
                    <div class="flex items-center justify-between">
                        <div class="flex items-center gap-3 flex-1 min-w-0">
                        ${{song.thumbnail_url ? 
                            `<img src="${{song.thumbnail_url}}" alt="" class="w-10 h-10 rounded" onerror="this.onerror=null; this.src='data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHdpZHRoPSI0OCIgaGVpZHRoPSI0OCIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiIGNsYXNzPSJ0ZXh0LXB1cnBsZS00MDAiPjxjaXJjbGUgY3g9IjEyIiBjeT0iMTIiIHI9IjEwIi8+PHBhdGggZD0iTTkgMTJsLTEgNFY4YTUgNSAwIDAgMSA1LTVtNCA2VjZhNCA0IDAgMCAwLTQtNCIvPjwvc3ZnPg==';">` : 
                            '<div class="w-10 h-10 bg-purple-600/20 rounded flex items-center justify-center"><i class="fas fa-music text-purple-400"></i></div>'
                        }}
                        <div class="flex-1 min-w-0">
                            <div class="font-medium text-sm truncate">${{song.track_name}}</div>
                            <div class="text-xs text-gray-400 truncate">${{song.artist_name}}</div>
                            <div class="text-xs text-gray-500">by ${{song.submitter_display}} ${{song.is_paid ? `• <span class="text-green-400">$$${{(song.amount_cents / 100).toFixed(2)}}</span>` : ''}}</div>
                        </div>
                    </div>
                    <div class="flex items-center gap-2">
                        ${{song.platform === 'spotify' ? `
                        <button onclick="playSpotifyTrack('${{song.track_id}}'); setTimeout(() => playRequest('${{song.id}}'), 100)" class="p-2 hover:bg-green-500/20 rounded-lg transition" title="${{window.spotifyPremium === false ? 'Open in Spotify app' : 'Play on Spotify Web Player'}}">
                            <i class="fab fa-spotify text-green-400"></i>
                        </button>
                        ` : ''}}
                        ${{song.platform === 'youtube' ? `
                        <button onclick="playYouTubeTrack('${{song.track_id}}'); setTimeout(() => playRequest('${{song.id}}'), 100)" class="p-2 hover:bg-red-600/20 rounded-lg transition" title="Play on YouTube">
                            <i class="fab fa-youtube text-red-500"></i>
                        </button>
                        ` : ''}}
                        ${{song.platform === 'custom' ? `
                        <button onclick="playCustomAudio('${{song.track_id}}', '${{song.track_name.replace(/'/g, "\\'")}}', '${{song.artist_name.replace(/'/g, "\\'")}}'); setTimeout(() => playRequest('${{song.id}}'), 100)" class="p-2 hover:bg-purple-600/20 rounded-lg transition" title="Play Custom Audio">
                            <i class="fas fa-music text-purple-500"></i>
                        </button>
                        ` : ''}}
                        <button onclick="skipRequest('${{song.id}}')" class="p-2 hover:bg-yellow-600/20 rounded-lg transition" title="Skip">
                            <i class="fas fa-forward text-yellow-500"></i>
                        </button>
                        <button onclick="copySongTitle(this, '${{song.track_name}} by ${{song.artist_name}}')" class="p-2 hover:bg-blue-600/20 rounded-lg transition" title="Copy song title">
                            <i class="fas fa-copy text-blue-500"></i>
                        </button>
                    </div>
                    </div>
                    ${{isPlaying ? `
                    <div class="w-full">
                        <div class="h-1 bg-gray-700 rounded-full overflow-hidden">
                            <div class="h-full bg-green-500 transition-all duration-1000 progress-bar" style="width: ${{progressPercent}}%"></div>
                        </div>
                        <div class="flex justify-between text-xs text-gray-500 mt-1">
                            <span class="progress-time">${{formatTime(song.progress_ms || 0)}}</span>
                            <span class="duration-time">${{formatTime(song.duration_ms || 0)}}</span>
                        </div>
                    </div>
                    ` : ''}}
                </div>
            `;
        }}

        function createFullRequestElement(song, index) {{
            return `
                <div class="glass rounded-lg p-4 flex items-center justify-between hover:bg-white/5 transition">
                    <div class="flex items-center gap-4 flex-1 min-w-0">
                        <div class="text-2xl font-bold text-gray-500">#${{index + 1}}</div>
                        ${{song.thumbnail_url ? 
                            `<img src="${{song.thumbnail_url}}" alt="" class="w-12 h-12 rounded" onerror="this.onerror=null; this.src='data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHdpZHRoPSI0OCIgaGVpZHRoPSI0OCIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiIGNsYXNzPSJ0ZXh0LXB1cnBsZS00MDAiPjxjaXJjbGUgY3g9IjEyIiBjeT0iMTIiIHI9IjEwIi8+PHBhdGggZD0iTTkgMTJsLTEgNFY4YTUgNSAwIDAgMSA1LTVtNCA2VjZhNCA0IDAgMCAwLTQtNCIvPjwvc3ZnPg==';">` : 
                            '<div class="w-12 h-12 bg-purple-600/20 rounded flex items-center justify-center"><i class="fas fa-music text-purple-400"></i></div>'
                        }}
                        <div class="flex-1 min-w-0">
                            <div class="font-semibold truncate">${{song.track_name}}</div>
                            <div class="text-sm text-gray-400 truncate">${{song.artist_name}}</div>
                            <div class="text-xs text-gray-500">Requested by ${{song.submitter_display}} ${{song.is_paid ? `• <span class="text-green-400">$$${{(song.amount_cents / 100).toFixed(2)}}</span>` : ''}}</div>
                        </div>
                    </div>
                    <div class="flex items-center gap-2">
                        ${{song.platform === 'spotify' ? `
                        <button onclick="playSpotifyTrack('${{song.track_id}}'); setTimeout(() => playRequest('${{song.id}}'), 100)" class="px-3 py-1.5 bg-green-500 hover:bg-green-600 rounded-lg transition text-sm">
                            <i class="fab fa-spotify mr-1"></i> Play
                        </button>
                        ` : ''}}
                        ${{song.platform === 'youtube' ? `
                        <button onclick="playYouTubeTrack('${{song.track_id}}'); setTimeout(() => playRequest('${{song.id}}'), 100)" class="px-3 py-1.5 bg-red-600 hover:bg-red-700 rounded-lg transition text-sm">
                            <i class="fab fa-youtube mr-1"></i> Play
                        </button>
                        ` : ''}}
                        ${{song.platform === 'custom' ? `
                        <button onclick="playCustomAudio('${{song.track_id}}', '${{song.track_name.replace(/'/g, "\\'")}}', '${{song.artist_name.replace(/'/g, "\\'")}}'); setTimeout(() => playRequest('${{song.id}}'), 100)" class="px-3 py-1.5 bg-purple-600 hover:bg-purple-700 rounded-lg transition text-sm">
                            <i class="fas fa-music mr-1"></i> Play
                        </button>
                        ` : ''}}
                        <button onclick="skipRequest('${{song.id}}')" class="px-3 py-1.5 bg-yellow-600 hover:bg-yellow-700 rounded-lg transition text-sm">
                            <i class="fas fa-forward mr-1"></i> Skip
                        </button>
                        <button onclick="copySongTitle(this, '${{song.track_name}} by ${{song.artist_name}}')" class="px-3 py-1.5 bg-blue-600 hover:bg-blue-700 rounded-lg transition text-sm">
                            <i class="fas fa-copy mr-1"></i> Copy
                        </button>
                    </div>
                </div>
            `;
        }}
        
        window.playRequest = async function(requestId) {{
            try {{
                const response = await fetch(`/api/requests/${{requestId}}/play`, {{ method: 'POST' }});
                if (response.ok) {{
                    showNotification('Success', 'Song marked as playing');
                    // Store the request ID globally
                    window.currentPlayingRequestId = requestId;
                    
                    // Refresh queue
                    refreshQueue();
                    
                    // If on played songs tab, refresh it
                    if (document.querySelector('[data-tab="played-songs"]').classList.contains('active')) {{
                        loadPlayedSongs();
                    }}
                }}
                else throw new Error('Failed to play request');
            }} catch (error) {{ showNotification('Error', 'Failed to play request', 'error'); }}
        }}
        
        window.skipRequest = async function(requestId) {{
            try {{
                const response = await fetch(`/api/requests/${{requestId}}/skip`, {{ method: 'POST' }});
                if (response.ok) showNotification('Success', 'Song skipped');
                else throw new Error('Failed to skip request');
            }} catch (error) {{ showNotification('Error', 'Failed to skip request', 'error'); }}
        }}
        
        window.copySongTitle = async function(button, textToCopy) {{
            try {{
                await navigator.clipboard.writeText(textToCopy);
                
                const originalContent = button.innerHTML;
                const isSmallButton = button.classList.contains('p-2');

                if (isSmallButton) {{
                    button.innerHTML = '<i class="fas fa-check text-green-500"></i>';
                }} else {{
                    button.innerHTML = '<i class="fas fa-check mr-1"></i>Copied!';
                }}
                
                button.disabled = true;
                
                setTimeout(() => {{
                    button.innerHTML = originalContent;
                    button.disabled = false;
                }}, 1500);
            }} catch (err) {{
                console.error('Failed to copy: ', err);
                showNotification('Error', 'Failed to copy to clipboard', 'error');
            }}
        }}
        
        async function clearQueue() {{
            if (!confirm('Are you sure you want to clear the entire queue? This cannot be undone.')) return;
            try {{
                const response = await fetch('/api/queue/clear', {{ method: 'POST' }});
                if (response.ok) {{
                    showNotification('Success', 'Queue cleared');
                    refreshQueue();
                }} else {{ throw new Error('Failed to clear queue'); }}
            }} catch (error) {{ showNotification('Error', 'Failed to clear queue', 'error'); }}
        }}
        
        async function playRequest(requestId) {{
            try {{
                const response = await fetch(`/api/requests/${{requestId}}/play`, {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    credentials: 'include'
                }});
                
                const data = await response.json();
                if (data.ok) {{
                    if (data.youtube_found) {{
                        // YouTube video will auto-play via WebSocket
                        showNotification('Success', 'Playing via YouTube', 'success');
                    }} else if (data.message) {{
                        // YouTube search failed, show fallback message
                        showNotification('Info', data.message, 'info');
                        
                        // If this is a Spotify track and YouTube search failed, 
                        // user needs to manually click the Spotify play button
                        const queueItem = document.querySelector(`[data-request-id="${{requestId}}"]`);
                        if (queueItem) {{
                            const spotifyButton = queueItem.querySelector('.fa-spotify')?.parentElement;
                            if (spotifyButton) {{
                                spotifyButton.classList.add('animate-pulse', 'ring-2', 'ring-green-500');
                                setTimeout(() => {{
                                    spotifyButton.classList.remove('animate-pulse', 'ring-2', 'ring-green-500');
                                }}, 3000);
                            }}
                        }}
                    }}
                    refreshQueue();
                }} else {{
                    throw new Error(data.detail || 'Failed to play request');
                }}
            }} catch (error) {{
                showNotification('Error', error.message, 'error');
            }}
        }}
        
        async function skipRequest(requestId) {{
            try {{
                const response = await fetch(`/api/requests/${{requestId}}/skip`, {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    credentials: 'include'
                }});
                
                if (response.ok) {{
                    showNotification('Success', 'Song skipped', 'success');
                    refreshQueue();
                }} else {{
                    throw new Error('Failed to skip request');
                }}
            }} catch (error) {{
                showNotification('Error', error.message, 'error');
            }}
        }}
        
        sidebarItems.forEach(item => {{
            item.addEventListener('click', (e) => {{
                e.preventDefault();
                showTab(item.getAttribute('data-tab'));
            }});
        }});
        
        const profilePictureClick = document.getElementById('profilePictureClick');
        if (profilePictureClick) {{
            profilePictureClick.addEventListener('click', () => showTab('profile'));
        }}
        
        liveToggleButton.addEventListener('click', toggleLive);

        mobileMenuButton.addEventListener('click', () => {{
            sidebar.classList.toggle('open');
            mobileBackdrop.classList.toggle('active');
        }});

        mobileBackdrop.addEventListener('click', () => {{
            sidebar.classList.remove('open');
            mobileBackdrop.classList.remove('active');
        }});

        if (showQrButton) showQrButton.addEventListener('click', showQrModal);
        if (closeQrModal) closeQrModal.addEventListener('click', hideQrModal);
        if (copyQrUrl) copyQrUrl.addEventListener('click', copyQrUrlToClipboard);
        if (qrModal) qrModal.addEventListener('click', (e) => {{ if (e.target === qrModal) hideQrModal(); }});
        
        document.addEventListener('keydown', (e) => {{
            if (e.key === 'Escape' && !qrModal.classList.contains('hidden')) hideQrModal();
        }});

        logoutButtons.forEach(button => {{
            button.closest('button').addEventListener('click', logout);
        }});

        if (uploadAvatarBtn) uploadAvatarBtn.addEventListener('click', () => avatarUpload.click());
        if (changeAvatarBtn) changeAvatarBtn.addEventListener('click', () => avatarUpload.click());
        if (uploadBannerBtn) uploadBannerBtn.addEventListener('click', () => bannerUpload.click());
        if (changeBannerBtn) changeBannerBtn.addEventListener('click', () => bannerUpload.click());
        if (avatarUpload) avatarUpload.addEventListener('change', () => handleImageUpload(avatarUpload, profileAvatarPreview, true));
        if (bannerUpload) bannerUpload.addEventListener('change', () => handleImageUpload(bannerUpload, bannerPreview, false));
        if (removeAvatarBtn) removeAvatarBtn.addEventListener('click', () => {{
            profileAvatarPreview.src = `https://api.dicebear.com/7.x/avataaars/svg?seed=${{STREAMER_USERNAME}}`;
            avatarUpload.value = '';
        }});
        if (removeBannerBtn) removeBannerBtn.addEventListener('click', () => {{
            bannerPreview.innerHTML = '<span class="text-white text-sm">No banner set</span>';
            bannerUpload.value = '';
        }});
        if (profileBio) profileBio.addEventListener('input', updateBioCount);
        if (saveProfileBtn) saveProfileBtn.addEventListener('click', saveProfile);
        if (resetProfileBtn) resetProfileBtn.addEventListener('click', resetProfile);
        
        const toggleRequestsBtn = document.getElementById('toggleRequestsBtn');
        const minTipAmountInput = document.getElementById('minTipAmount');
        // TODO: Re-enable after migration: const hideEarningsCardCheckbox = document.getElementById('hide-earnings-card');
        const saveSettingsButton = document.getElementById('save-settings-button');
        const savedIndicator = document.getElementById('settings-saved-indicator');
        
        if (saveSettingsButton) {{
            saveSettingsButton.style.display = 'none';
        }}
        
        async function saveSettings() {{
            const accepting_requests = toggleRequestsBtn.checked;
            const minTipAmount = parseFloat(minTipAmountInput.value);
            let min_tip_amount_cents = null;

            if (!isNaN(minTipAmount) && minTipAmount >= 0) {{
                min_tip_amount_cents = Math.round(minTipAmount * 100);
            }}

            // TODO: Re-enable after migration: const hide_earnings_card = hideEarningsCardCheckbox ? hideEarningsCardCheckbox.checked : false;
            const settingsData = {{ accepting_requests, min_tip_amount_cents }};
            
            try {{
                const response = await fetch('/api/settings', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    credentials: 'include',
                    body: JSON.stringify(settingsData)
                }});
                
                const data = await response.json();
                
                if (response.ok) {{
                    updateRequestStatus(accepting_requests);
                    // TODO: Re-enable after migration: updateEarningsCardVisibility(hide_earnings_card);
                    clearTimeout(saveTimeout);
                    savedIndicator.style.opacity = '1';
                    saveTimeout = setTimeout(() => {{
                        savedIndicator.style.opacity = '0';
                    }}, 2000);
                }} else {{
                    throw new Error(data.detail || 'Failed to save settings');
                }}
            }} catch (error) {{
                console.error('Error saving settings:', error);
                showNotification('Error', error.message, 'error');
            }}
        }}
        
        function updateRequestStatus(accepting) {{
            if (requestStatusIcon && requestStatusText) {{
                if (accepting) {{
                    requestStatusIcon.className = 'fas fa-circle-check text-green-500 text-xl';
                    requestStatusText.textContent = 'Accepting Requests';
                }} else {{
                    requestStatusIcon.className = 'fas fa-circle-xmark text-red-500 text-xl';
                    requestStatusText.textContent = 'Not Accepting Requests';
                }}
            }}
        }}
        
        function updateEarningsCardVisibility(hideCard) {{
            const earningsCard = document.getElementById('earnings-card');
            if (earningsCard) {{
                if (hideCard) {{
                    earningsCard.style.display = 'none';
                }} else {{
                    earningsCard.style.display = 'block';
                }}
            }}
        }}
        
        // TODO: Re-enable after migration:
        // Initialize earnings card visibility based on user settings
        // if (user && user.streamer_settings && user.streamer_settings.hide_earnings_card) {{
        //     updateEarningsCardVisibility(true);
        //     if (hideEarningsCardCheckbox) {{
        //         hideEarningsCardCheckbox.checked = true;
        //     }}
        // }}
        
        if (toggleRequestsBtn) {{
            toggleRequestsBtn.addEventListener('change', saveSettings);
        }}
        if (minTipAmountInput) {{
            minTipAmountInput.addEventListener('change', saveSettings);
        }}
        // TODO: Re-enable after migration:
        // if (hideEarningsCardCheckbox) {{
        //     hideEarningsCardCheckbox.addEventListener('change', saveSettings);
        // }}
        
        const refreshQueueBtn = document.getElementById('refresh-queue-button');
        const clearQueueBtn = document.getElementById('clear-queue-button');
        
        if (refreshQueueBtn) refreshQueueBtn.addEventListener('click', refreshQueue);
        if (clearQueueBtn) clearQueueBtn.addEventListener('click', clearQueue);
        
        // Initialize Spotify Web Player if access token is available
        if (SPOTIFY_ACCESS_TOKEN) {{
            initializeSpotifyPlayer();
        }}
        
        // Initialize Custom Audio Player with delay to ensure DOM is ready
        setTimeout(initializeCustomAudioPlayer, 100);
        
        connectWebSocket();
    }});
    
    // Spotify Web Player functionality
    let spotifyPlayer = null;
    let spotifyDeviceId = null;
    let spotifyInitialized = false;
    let spotifyRetryCount = 0;
    const MAX_RETRY_COUNT = 3;
    
    function initializeSpotifyPlayer() {{
        if (!SPOTIFY_ACCESS_TOKEN) {{
            console.log('No Spotify access token available');
            updateSpotifyStatus('failed', 'No access token. Please reconnect Spotify.');
            return;
        }}
        
        console.log('Initializing Spotify Web Player...');
        updateSpotifyStatus('connecting', 'Loading Spotify SDK...');
        
        // Simple SDK ready check - use global callback like working app
        window.onSpotifyWebPlaybackSDKReady = () => {{
            console.log('Spotify SDK ready, setting up player...');
            setupSpotifyPlayer();
        }};
        
        // If SDK is already loaded, initialize immediately
        if (window.Spotify && window.Spotify.Player) {{
            setupSpotifyPlayer();
        }}
    }}
    
    function setupSpotifyPlayer() {{
        if (spotifyInitialized) {{
            console.log('Spotify player already initialized');
            return;
        }}
        
        console.log('Creating Spotify Player...');
        spotifyPlayer = new Spotify.Player({{
            name: 'StreamBeatz Web Player',
            getOAuthToken: cb => {{ cb(SPOTIFY_ACCESS_TOKEN); }},
            volume: 0.5
        }});
        
        // Handle player events
        spotifyPlayer.addListener('ready', ({{ device_id }}) => {{
            spotifyDeviceId = device_id;
            spotifyInitialized = true;
            updateSpotifyStatus('connected', 'Web player ready! Device ID: ' + device_id);
            console.log('Spotify Player ready with device ID:', device_id);
        }});
        
        spotifyPlayer.addListener('not_ready', ({{ device_id }}) => {{
            updateSpotifyStatus('failed', 'Player offline: ' + device_id);
            spotifyInitialized = false;
        }});
        
        spotifyPlayer.addListener('player_state_changed', state => {{
            console.log('Player state changed:', state);
            if (state) {{
                spotifyCurrentTrack = state.track_window.current_track;
                // Update player bar button if Spotify is the current platform
                if (currentPlayerBarPlatform === 'spotify') {{
                    updatePlayerBarPlayButton(!state.paused);
                }}
            }}
        }});
        
        // Handle errors
        spotifyPlayer.addListener('initialization_error', ({{ message }}) => {{
            console.error('Spotify initialization error:', message);
            updateSpotifyStatus('failed', 'Initialization failed: ' + message);
        }});
        
        spotifyPlayer.addListener('authentication_error', ({{ message }}) => {{
            console.error('Spotify authentication error:', message);
            updateSpotifyStatus('failed', 'Authentication failed: ' + message);
            // Show Premium requirement warning
            if (message.includes('PREMIUM_REQUIRED')) {{
                window.spotifyPremium = false;
                updateSpotifyStatus('premium_required', 'Premium account required for web playback');
            }}
        }});
        
        spotifyPlayer.addListener('account_error', ({{ message }}) => {{
            console.error('Spotify account error:', message);
            window.spotifyPremium = false;
            updateSpotifyStatus('premium_required', 'Premium account required');
        }});
        
        // Connect the player
        spotifyPlayer.connect();
    }}
    
    async function validateAndRefreshToken() {{
        if (!SPOTIFY_ACCESS_TOKEN) {{
            throw new Error('No access token available');
        }}
        
        // For now, just return the token - token refresh should be handled server-side
        return SPOTIFY_ACCESS_TOKEN;
    }}
    
    async function playSpotifyTrack(trackId, skipHistory = false) {{
        // Check if player is ready
        if (!spotifyDeviceId) {{
            showNotification('Player Not Ready', 'Spotify player not ready yet. Please wait.', 'warning');
            return;
        }}
        
        const trackUri = trackId.startsWith('spotify:') ? trackId : `spotify:track:${{trackId}}`;
        console.log('Playing track:', trackUri);
        
        try {{
            // Use the working app's simplified approach
            const response = await fetch(`https://api.spotify.com/v1/me/player/play?device_id=${{spotifyDeviceId}}`, {{
                method: 'PUT',
                headers: {{
                    'Content-Type': 'application/json',
                    'Authorization': `Bearer ${{SPOTIFY_ACCESS_TOKEN}}`
                }},
                body: JSON.stringify({{ uris: [trackUri] }})
            }});
            
            if (response.ok || response.status === 204) {{
                console.log('Playing:', trackUri);
                showNotification('🎵 Playing on Spotify', 'Track started in web player', 'success');
                
                // Show player UI
                showSpotifyPlayer();
                startSpotifyProgress();
                
                // Get track info and update UI
                try {{
                    const trackResponse = await fetch(`https://api.spotify.com/v1/tracks/${{trackId.replace('spotify:track:', '')}}`, {{
                        headers: {{ 'Authorization': `Bearer ${{SPOTIFY_ACCESS_TOKEN}}` }}
                    }});
                    if (trackResponse.ok) {{
                        const trackData = await trackResponse.json();
                        const trackName = trackData.name;
                        const artistName = trackData.artists.map(a => a.name).join(', ');
                        
                        updateSpotifyTrackInfo({{
                            track_name: trackName,
                            artist_name: artistName,
                            duration_ms: trackData.duration_ms
                        }});
                        
                        // Show player bar and overlay controls
                        showPlayerBar(trackName, artistName, 'spotify', trackId.replace('spotify:track:', ''), window.currentPlayingRequestId);
                        
                        // Auto-add to played history
                        autoAddToPlayedHistory(trackId.replace('spotify:track:', ''), trackName, artistName, 'spotify', trackData.duration_ms, null, 0, skipHistory);
                    }}
                }} catch (error) {{
                    console.log('Could not fetch track details:', error);
                }}
            }} else {{
                throw new Error('Playback failed');
            }}
        }} catch (error) {{
            console.error('Playback error:', error);
            showNotification('Playback Error', 'Failed to play track. Please try again.', 'error');
        }}
    }}
    
    // Update Spotify status indicator
    function updateSpotifyStatus(status, message) {{
        const statusElement = document.getElementById('spotify-web-player-status');
        if (!statusElement) return;
        
        const iconMap = {{
            'connecting': 'fas fa-circle-notch fa-spin',
            'connected': 'fas fa-check-circle',
            'failed': 'fas fa-exclamation-triangle',
            'retrying': 'fas fa-circle-notch fa-spin'
        }};
        
        const colorMap = {{
            'connecting': 'text-yellow-400',
            'connected': 'text-green-400',
            'failed': 'text-red-400',
            'retrying': 'text-yellow-400'
        }};
        
        const icon = iconMap[status] || 'fas fa-circle';
        const color = colorMap[status] || 'text-gray-400';
        
        statusElement.className = `text-xs mt-1 ${{color}}`;
        statusElement.innerHTML = `<i class="${{icon}} mr-1"></i>${{message}}`;
    }}
    
    // Function to play on active Spotify device (for non-Premium users)
    async function playOnActiveDevice(trackId) {{
        const trackUri = trackId.startsWith('spotify:') ? trackId : `spotify:track:${{trackId}}`;
        
        try {{
            // First, get available devices
            const devicesResponse = await fetch('https://api.spotify.com/v1/me/player/devices', {{
                headers: {{
                    'Authorization': `Bearer ${{SPOTIFY_ACCESS_TOKEN}}`
                }}
            }});
            
            if (!devicesResponse.ok) {{
                throw new Error('Failed to get devices');
            }}
            
            const devices = await devicesResponse.json();
            const activeDevice = devices.devices.find(d => d.is_active) || devices.devices[0];
            
            if (!activeDevice) {{
                throw new Error('No active Spotify device found');
            }}
            
            // Try to play on the active device
            const playResponse = await fetch(`https://api.spotify.com/v1/me/player/play?device_id=${{activeDevice.id}}`, {{
                method: 'PUT',
                headers: {{
                    'Authorization': `Bearer ${{SPOTIFY_ACCESS_TOKEN}}`,
                    'Content-Type': 'application/json'
                }},
                body: JSON.stringify({{
                    uris: [trackUri],
                    position_ms: 0
                }})
            }});
            
            if (playResponse.ok || playResponse.status === 204) {{
                showNotification(
                    '🎵 Playing on Spotify',
                    `Playing on ${{activeDevice.name}}`,
                    'success'
                );
                return true;
            }} else if (playResponse.status === 403) {{
                // This is expected for non-Premium users
                throw new Error('Premium required for remote control');
            }}
            
            throw new Error('Failed to play track');
        }} catch (error) {{
            console.log('playOnActiveDevice error:', error);
            throw error;
        }}
    }}
    
    // Add manual retry function for failed connections
    window.retrySpotifyConnection = function() {{
        console.log('Manually retrying Spotify connection...');
        spotifyInitialized = false;
        spotifyRetryCount = 0;
        spotifyDeviceId = null;
        
        if (spotifyPlayer) {{
            spotifyPlayer.disconnect();
            spotifyPlayer = null;
        }}
        
        updateSpotifyStatus('connecting', 'Reconnecting to Spotify...');
        showNotification('Retrying Connection', 'Attempting to reconnect to Spotify...', 'info');
        setTimeout(() => {{
            initializeSpotifyPlayer();
        }}, 1000);
    }};
    
    // Spotify Player UI Controls
    let spotifyCurrentTrack = null;
    let spotifyProgressInterval = null;
    
    function showSpotifyPlayer() {{
        const playerContainer = document.getElementById('spotify-player-container');
        if (playerContainer) {{
            playerContainer.classList.remove('hidden');
        }}
    }}
    
    function hideSpotifyPlayer() {{
        const playerContainer = document.getElementById('spotify-player-container');
        if (playerContainer) {{
            playerContainer.classList.add('hidden');
        }}
        stopSpotifyProgress();
    }}
    
    function toggleSpotifyPlayer() {{
        const playerContainer = document.getElementById('spotify-player-container');
        if (playerContainer) {{
            if (playerContainer.classList.contains('hidden')) {{
                showSpotifyPlayer();
            }} else {{
                hideSpotifyPlayer();
            }}
        }}
    }}
    
    function updateSpotifyTrackInfo(trackData) {{
        const titleEl = document.getElementById('spotify-track-title');
        const artistEl = document.getElementById('spotify-artist-name');
        
        if (titleEl) titleEl.textContent = trackData.track_name || 'Unknown Track';
        if (artistEl) artistEl.textContent = trackData.artist_name || 'Unknown Artist';
        
        spotifyCurrentTrack = trackData;
    }}
    
    async function toggleSpotifyPlayback() {{
        if (!spotifyPlayer) {{
            showNotification('Spotify Not Connected', 'Please connect your Spotify account', 'error');
            return;
        }}
        
        try {{
            const state = await spotifyPlayer.getCurrentState();
            if (state && state.paused) {{
                await spotifyPlayer.resume();
            }} else {{
                await spotifyPlayer.pause();
            }}
        }} catch (error) {{
            console.error('Error toggling Spotify playback:', error);
            showNotification('Playback Error', 'Failed to control Spotify playback', 'error');
        }}
    }}
    
    async function seekSpotify(seconds) {{
        if (!spotifyPlayer) return;
        
        try {{
            const state = await spotifyPlayer.getCurrentState();
            if (state) {{
                const newPosition = Math.max(0, Math.min(state.duration, state.position + (seconds * 1000)));
                await spotifyPlayer.seek(newPosition);
            }}
        }} catch (error) {{
            console.error('Error seeking Spotify:', error);
        }}
    }}
    
    async function onSpotifySeek(value) {{
        if (!spotifyPlayer || !spotifyCurrentTrack) return;
        
        try {{
            const duration = spotifyCurrentTrack.duration_ms || 180000;
            const seekTime = (value / 100) * duration;
            await spotifyPlayer.seek(seekTime);
        }} catch (error) {{
            console.error('Error seeking Spotify:', error);
        }}
    }}
    
    async function setSpotifyVolume(volume) {{
        if (!spotifyPlayer) return;
        
        try {{
            await spotifyPlayer.setVolume(volume / 100);
            updateSpotifyVolumeIcon(volume);
        }} catch (error) {{
            console.error('Error setting Spotify volume:', error);
        }}
    }}
    
    async function toggleSpotifyMute() {{
        if (!spotifyPlayer) return;
        
        try {{
            const state = await spotifyPlayer.getCurrentState();
            const volumeSlider = document.getElementById('spotify-volume');
            
            if (state.volume === 0) {{
                // Unmute to 50%
                await spotifyPlayer.setVolume(0.5);
                if (volumeSlider) volumeSlider.value = 50;
                updateSpotifyVolumeIcon(50);
            }} else {{
                // Mute
                await spotifyPlayer.setVolume(0);
                updateSpotifyVolumeIcon(0);
            }}
        }} catch (error) {{
            console.error('Error toggling Spotify mute:', error);
        }}
    }}
    
    function updateSpotifyVolumeIcon(volume) {{
        const icon = document.getElementById('spotify-volume-icon');
        if (!icon) return;
        
        icon.className = volume === 0 
            ? 'fas fa-volume-mute' 
            : volume < 50 
            ? 'fas fa-volume-down' 
            : 'fas fa-volume-up';
    }}
    
    function startSpotifyProgress() {{
        stopSpotifyProgress();
        
        spotifyProgressInterval = setInterval(async () => {{
            if (!spotifyPlayer) {{
                stopSpotifyProgress();
                return;
            }}
            
            try {{
                const state = await spotifyPlayer.getCurrentState();
                if (state && state.track_window.current_track) {{
                    const progress = (state.position / state.duration) * 100;
                    const progressBar = document.getElementById('spotify-progress');
                    const currentTimeEl = document.getElementById('spotify-current-time');
                    const durationEl = document.getElementById('spotify-duration');
                    
                    if (progressBar) progressBar.value = progress;
                    if (currentTimeEl) currentTimeEl.textContent = formatTime(state.position);
                    if (durationEl) durationEl.textContent = formatTime(state.duration);
                    
                    // Update play/pause button
                    const playButton = document.getElementById('spotify-play-button');
                    const icon = playButton?.querySelector('i');
                    if (icon) {{
                        if (state.paused) {{
                            icon.classList.remove('fa-pause');
                            icon.classList.add('fa-play');
                        }} else {{
                            icon.classList.remove('fa-play');
                            icon.classList.add('fa-pause');
                        }}
                    }}
                }}
            }} catch (error) {{
                // Silently handle errors to avoid spamming console
            }}
        }}, 1000);
    }}
    
    function stopSpotifyProgress() {{
        if (spotifyProgressInterval) {{
            clearInterval(spotifyProgressInterval);
            spotifyProgressInterval = null;
        }}
    }}
    
    // YouTube Player functionality
    let youtubePlayer = null;
    let youtubePlayerReady = false;
    let youtubeCurrentTrack = null;
    let youtubeProgressInterval = null;
    
    // This function is called by YouTube IFrame API when it's ready
    window.onYouTubeIframeAPIReady = function() {{
        console.log('YouTube IFrame API ready');
        initializeYouTubePlayer();
    }};
    
    function initializeYouTubePlayer() {{
        console.log('Initializing YouTube player...');
        youtubePlayer = new YT.Player('youtube-player', {{
            height: '0',
            width: '0',
            playerVars: {{
                'autoplay': 1,
                'controls': 0,
                'disablekb': 1,
                'fs': 0,
                'iv_load_policy': 3,
                'modestbranding': 1,
                'playsinline': 1,
                'rel': 0,
                'showinfo': 0
            }},
            events: {{
                'onReady': onYouTubePlayerReady,
                'onStateChange': onYouTubePlayerStateChange,
                'onError': onYouTubePlayerError
            }}
        }});
    }}
    
    function onYouTubePlayerReady(event) {{
        console.log('YouTube player ready');
        youtubePlayerReady = true;
    }}
    
    function onYouTubePlayerStateChange(event) {{
        const playButton = document.getElementById('youtube-play-button');
        const icon = playButton?.querySelector('i');
        
        if (event.data === YT.PlayerState.PLAYING) {{
            console.log('YouTube playing');
            if (icon) {{
                icon.classList.remove('fa-play');
                icon.classList.add('fa-pause');
            }}
            startYouTubeProgress();
            // Update player bar button if YouTube is the current platform
            if (currentPlayerBarPlatform === 'youtube') {{
                updatePlayerBarPlayButton(true);
            }}
        }} else if (event.data === YT.PlayerState.PAUSED) {{
            console.log('YouTube paused');
            if (icon) {{
                icon.classList.remove('fa-pause');
                icon.classList.add('fa-play');
            }}
            stopYouTubeProgress();
            // Update player bar button if YouTube is the current platform
            if (currentPlayerBarPlatform === 'youtube') {{
                updatePlayerBarPlayButton(false);
            }}
        }} else if (event.data === YT.PlayerState.ENDED) {{
            console.log('YouTube video ended');
            stopYouTubeProgress();
            hideYouTubePlayer();
        }}
    }}
    
    function onYouTubePlayerError(event) {{
        console.error('YouTube player error:', event.data);
        let errorMessage = 'YouTube playback error';
        
        switch(event.data) {{
            case 2:
                errorMessage = 'Invalid video ID';
                break;
            case 5:
                errorMessage = 'HTML5 player error';
                break;
            case 100:
                errorMessage = 'Video not found';
                break;
            case 101:
            case 150:
                errorMessage = 'Video not embeddable';
                break;
        }}
        
        showNotification('YouTube Error', errorMessage, 'error');
    }}
    
    async function playYouTubeTrack(videoId, skipHistory = false) {{
        console.log('Playing YouTube track:', videoId);
        
        if (!youtubePlayerReady || !youtubePlayer) {{
            showNotification('YouTube Not Ready', 'YouTube player is initializing. Please try again in a moment.', 'warning');
            initializeYouTubePlayer();
            return;
        }}
        
        // Show the player container
        const playerContainer = document.getElementById('youtube-player-container');
        if (playerContainer) {{
            playerContainer.classList.remove('hidden');
        }}
        
        // Load and play the video
        youtubePlayer.loadVideoById(videoId);
        youtubeCurrentTrack = {{ videoId }};
        
        // Fetch video info to update the UI
        try {{
            const response = await fetch(`/api/youtube/info?video_id=${{videoId}}`);
            if (response.ok) {{
                const data = await response.json();
                updateYouTubeTrackInfo(data);
                
                // Show player bar and overlay controls
                showPlayerBar(data.track_name || 'Unknown Track', data.artist_name || 'Unknown Channel', 'youtube', videoId, window.currentPlayingRequestId);
                
                // Auto-add to played history
                autoAddToPlayedHistory(videoId, data.track_name || 'Unknown Track', data.artist_name || 'Unknown Channel', 'youtube', data.duration_ms || 0, null, 0, skipHistory);
            }}
        }} catch (error) {{
            console.error('Failed to fetch YouTube video info:', error);
        }}
        
        showNotification('🎵 Playing on YouTube', 'Track started in YouTube player', 'success');
    }}
    
    function updateYouTubeTrackInfo(trackData) {{
        const titleEl = document.getElementById('youtube-track-title');
        const channelEl = document.getElementById('youtube-channel-name');
        
        if (titleEl) titleEl.textContent = trackData.track_name || 'Unknown Track';
        if (channelEl) channelEl.textContent = trackData.artist_name || 'Unknown Channel';
    }}
    
    function toggleYouTubePlayback() {{
        if (!youtubePlayer) return;
        
        const state = youtubePlayer.getPlayerState();
        if (state === YT.PlayerState.PLAYING) {{
            youtubePlayer.pauseVideo();
        }} else {{
            youtubePlayer.playVideo();
        }}
    }}
    
    function seekYouTube(seconds) {{
        if (!youtubePlayer) return;
        
        const currentTime = youtubePlayer.getCurrentTime();
        const duration = youtubePlayer.getDuration();
        const newTime = Math.max(0, Math.min(duration, currentTime + seconds));
        
        youtubePlayer.seekTo(newTime, true);
    }}
    
    function onYouTubeSeek(value) {{
        if (!youtubePlayer) return;
        
        const duration = youtubePlayer.getDuration();
        const seekTime = (value / 100) * duration;
        youtubePlayer.seekTo(seekTime, true);
    }}
    
    function setYouTubeVolume(volume) {{
        if (!youtubePlayer) return;
        
        youtubePlayer.setVolume(volume);
        updateVolumeIcon(volume);
    }}
    
    function toggleYouTubeMute() {{
        if (!youtubePlayer) return;
        
        if (youtubePlayer.isMuted()) {{
            youtubePlayer.unMute();
            const volume = youtubePlayer.getVolume();
            document.getElementById('youtube-volume').value = volume;
            updateVolumeIcon(volume);
        }} else {{
            youtubePlayer.mute();
            updateVolumeIcon(0);
        }}
    }}
    
    function updateVolumeIcon(volume) {{
        const icon = document.getElementById('youtube-volume-icon');
        if (!icon) return;
        
        icon.className = volume === 0 || (youtubePlayer && youtubePlayer.isMuted()) 
            ? 'fas fa-volume-mute' 
            : volume < 50 
            ? 'fas fa-volume-down' 
            : 'fas fa-volume-up';
    }}
    
    function startYouTubeProgress() {{
        stopYouTubeProgress();
        
        youtubeProgressInterval = setInterval(() => {{
            if (!youtubePlayer) {{
                stopYouTubeProgress();
                return;
            }}
            
            const currentTime = youtubePlayer.getCurrentTime();
            const duration = youtubePlayer.getDuration();
            
            if (duration > 0) {{
                const progress = (currentTime / duration) * 100;
                const progressBar = document.getElementById('youtube-progress');
                const currentTimeEl = document.getElementById('youtube-current-time');
                const durationEl = document.getElementById('youtube-duration');
                
                if (progressBar) progressBar.value = progress;
                if (currentTimeEl) currentTimeEl.textContent = formatTime(currentTime * 1000);
                if (durationEl) durationEl.textContent = formatTime(duration * 1000);
            }}
        }}, 100);
    }}
    
    function stopYouTubeProgress() {{
        if (youtubeProgressInterval) {{
            clearInterval(youtubeProgressInterval);
            youtubeProgressInterval = null;
        }}
    }}
    
    function toggleYouTubePlayer() {{
        const playerContainer = document.getElementById('youtube-player-container');
        if (playerContainer) {{
            if (playerContainer.classList.contains('hidden')) {{
                playerContainer.classList.remove('hidden');
            }} else {{
                hideYouTubePlayer();
            }}
        }}
    }}
    
    function hideYouTubePlayer() {{
        const playerContainer = document.getElementById('youtube-player-container');
        if (playerContainer) {{
            playerContainer.classList.add('hidden');
        }}
        
        if (youtubePlayer) {{
            youtubePlayer.stopVideo();
        }}
        
        stopYouTubeProgress();
    }}
    
    // Initialize YouTube player if API is already loaded
    if (typeof YT !== 'undefined' && YT.Player) {{
        initializeYouTubePlayer();
    }}
    
    // Auto-add to played songs history
    async function autoAddToPlayedHistory(trackId, trackName, artistName, platform, durationMs = 0, requesterName = null, tipAmount = 0, skipIfReplay = false) {{
        // Skip adding to history if this is a replay from history
        if (skipIfReplay) {{
            console.log('Skipping history addition - replay from history');
            return;
        }}
        
        try {{
            const songData = {{
                track_id: trackId,
                track_name: trackName,
                artist_name: artistName,
                platform: platform,
                duration_ms: durationMs,
                requester_name: requesterName,
                tip_amount: tipAmount
            }};
            
            console.log('Auto-adding to played history:', songData);
            
            const response = await fetch('/api/played-songs', {{
                method: 'POST',
                headers: {{
                    'Content-Type': 'application/json'
                }},
                body: JSON.stringify(songData)
            }});
            
            if (response.ok) {{
                const data = await response.json();
                console.log(`Successfully ${{data.action}} played history entry`);
                // Refresh played songs list if we're on that tab
                const playedTab = document.querySelector('[data-tab="played-songs"]');
                if (playedTab && playedTab.classList.contains('active')) {{
                    loadPlayedSongs();
                }}
            }} else {{
                console.error('Failed to add to played history:', response.status);
            }}
        }} catch (error) {{
            console.error('Error adding to played history:', error);
        }}
    }}

    // Custom Audio Player Functions
    let customAudioElement = null;
    let customAudioProgressInterval = null;
    let isCustomAudioSeeking = false;
    let customAudioSeekTimeout = null;
    
    function initializeCustomAudioPlayer() {{
        console.log('Initializing custom audio player...');
        customAudioElement = document.getElementById('custom-audio-element');
        if (customAudioElement) {{
            customAudioElement.addEventListener('loadedmetadata', updateCustomAudioDuration);
            customAudioElement.addEventListener('timeupdate', updateCustomAudioProgress);
            customAudioElement.addEventListener('ended', onCustomAudioEnded);
            customAudioElement.addEventListener('seeking', () => {{ isCustomAudioSeeking = true; }});
            customAudioElement.addEventListener('seeked', () => {{ isCustomAudioSeeking = false; }});
            // Add play/pause event listeners to update player bar
            customAudioElement.addEventListener('play', () => {{
                updateCustomAudioPlayButton(true);
                if (currentPlayerBarPlatform === 'custom') {{
                    updatePlayerBarPlayButton(true);
                }}
            }});
            customAudioElement.addEventListener('pause', () => {{
                updateCustomAudioPlayButton(false);
                if (currentPlayerBarPlatform === 'custom') {{
                    updatePlayerBarPlayButton(false);
                }}
            }});
            console.log('Custom audio element event listeners attached');
        }} else {{
            console.log('Custom audio element not found');
        }}
        
        // Ensure slider event handlers are properly attached
        const progressSlider = document.getElementById('custom-audio-progress');
        const volumeSlider = document.getElementById('custom-audio-volume');
        
        if (progressSlider) {{
            // Remove all previous event listeners to prevent conflicts
            progressSlider.removeEventListener('input', onCustomAudioSeek);
            progressSlider.removeEventListener('change', onCustomAudioSeek);
            progressSlider.removeEventListener('mouseup', onCustomAudioSeek);
            
            // Add single unified event handler with debouncing
            progressSlider.addEventListener('mousedown', function() {{
                isCustomAudioSeeking = true;
            }});
            
            progressSlider.addEventListener('input', function(e) {{
                if (customAudioSeekTimeout) {{
                    clearTimeout(customAudioSeekTimeout);
                }}
                isCustomAudioSeeking = true;
                
                // Debounce the seeking to prevent multiple rapid seeks
                customAudioSeekTimeout = setTimeout(() => {{
                    onCustomAudioSeek(e.target.value);
                }}, 100);
            }});
            
            progressSlider.addEventListener('mouseup', function(e) {{
                if (customAudioSeekTimeout) {{
                    clearTimeout(customAudioSeekTimeout);
                }}
                onCustomAudioSeek(e.target.value);
                // Reset seeking state after a short delay
                setTimeout(() => {{
                    isCustomAudioSeeking = false;
                }}, 200);
            }});
            
            console.log('Progress slider event listeners attached');
        }} else {{
            console.log('Progress slider not found');
        }}
        
        if (volumeSlider) {{
            volumeSlider.addEventListener('input', function(e) {{
                console.log('Volume slider input:', e.target.value);
                setCustomAudioVolume(e.target.value);
            }});
            // Also add change event for better compatibility
            volumeSlider.addEventListener('change', function(e) {{
                console.log('Volume slider change:', e.target.value);
                setCustomAudioVolume(e.target.value);
            }});
            // Add mouseup for when user releases slider
            volumeSlider.addEventListener('mouseup', function(e) {{
                console.log('Volume slider mouseup:', e.target.value);
                setCustomAudioVolume(e.target.value);
            }});
            console.log('Volume slider event listeners attached');
        }} else {{
            console.log('Volume slider not found');
        }}
    }}
    
    function playCustomAudio(audioId, title, artist, skipHistory = false) {{
        if (!customAudioElement) {{
            initializeCustomAudioPlayer();
        }}
        
        // Reset seeking state and clean up any pending timeouts
        isCustomAudioSeeking = false;
        if (customAudioSeekTimeout) {{
            clearTimeout(customAudioSeekTimeout);
            customAudioSeekTimeout = null;
        }}
        
        // Show player
        const playerContainer = document.getElementById('custom-audio-player-container');
        if (playerContainer) {{
            playerContainer.classList.remove('hidden');
        }}
        
        // Update track info
        document.getElementById('custom-audio-track-title').textContent = title;
        document.getElementById('custom-audio-artist-name').textContent = artist || 'Unknown Artist';
        
        // Remove any existing canplay listeners to prevent accumulation
        const newAudioElement = customAudioElement.cloneNode(true);
        customAudioElement.parentNode.replaceChild(newAudioElement, customAudioElement);
        customAudioElement = newAudioElement;
        
        // Re-attach core event listeners
        customAudioElement.addEventListener('loadedmetadata', updateCustomAudioDuration);
        customAudioElement.addEventListener('timeupdate', updateCustomAudioProgress);
        customAudioElement.addEventListener('ended', onCustomAudioEnded);
        customAudioElement.addEventListener('seeking', () => {{ isCustomAudioSeeking = true; }});
        customAudioElement.addEventListener('seeked', () => {{ isCustomAudioSeeking = false; }});
        // Re-attach play/pause event listeners for player bar
        customAudioElement.addEventListener('play', () => {{
            updateCustomAudioPlayButton(true);
            if (currentPlayerBarPlatform === 'custom') {{
                updatePlayerBarPlayButton(true);
            }}
        }});
        customAudioElement.addEventListener('pause', () => {{
            updateCustomAudioPlayButton(false);
            if (currentPlayerBarPlatform === 'custom') {{
                updatePlayerBarPlayButton(false);
            }}
        }});
        
        // Set audio source
        customAudioElement.src = `/api/audio/stream/${{audioId}}`;
        customAudioElement.load();
        
        // Play after load - use single event listener with once: true
        customAudioElement.addEventListener('canplay', function playHandler() {{
            customAudioElement.play().then(() => {{
                updateCustomAudioPlayButton(true);
                startCustomAudioProgress();
                
                // Show player bar and overlay controls
                showPlayerBar(title, artist || 'Unknown Artist', 'custom', audioId, window.currentPlayingRequestId);
                
                // Auto-add to played history (skip if replaying from history)
                autoAddToPlayedHistory(audioId, title, artist || 'Unknown Artist', 'custom', 0, null, 0, skipHistory);
            }}).catch(error => {{
                console.error('Error playing custom audio:', error);
            }});
        }}, {{ once: true }});
    }}
    
    function toggleCustomAudioPlayback() {{
        if (!customAudioElement) return;
        
        if (customAudioElement.paused) {{
            customAudioElement.play();
            updateCustomAudioPlayButton(true);
            startCustomAudioProgress();
            // Update player bar button if custom audio is the current platform
            if (currentPlayerBarPlatform === 'custom') {{
                updatePlayerBarPlayButton(true);
            }}
        }} else {{
            customAudioElement.pause();
            updateCustomAudioPlayButton(false);
            stopCustomAudioProgress();
            // Update player bar button if custom audio is the current platform
            if (currentPlayerBarPlatform === 'custom') {{
                updatePlayerBarPlayButton(false);
            }}
        }}
    }}
    
    function updateCustomAudioPlayButton(isPlaying) {{
        const playButton = document.getElementById('custom-audio-play-button');
        const icon = playButton.querySelector('i');
        if (isPlaying) {{
            icon.className = 'fas fa-pause';
        }} else {{
            icon.className = 'fas fa-play';
        }}
    }}
    
    function seekCustomAudio(seconds) {{
        if (!customAudioElement || !customAudioElement.duration) return;
        
        isCustomAudioSeeking = true;
        const newTime = Math.max(0, Math.min(customAudioElement.duration, customAudioElement.currentTime + seconds));
        
        try {{
            customAudioElement.currentTime = newTime;
            // Update display immediately for better UX
            document.getElementById('custom-audio-current-time').textContent = formatTime(newTime * 1000);
            const progress = (newTime / customAudioElement.duration) * 100;
            document.getElementById('custom-audio-progress').value = progress;
            
            // Update bottom player bar during seek
            if (currentPlayerBarPlatform === 'custom') {{
                updatePlayerBarProgress(newTime * 1000, customAudioElement.duration * 1000);
            }}
        }} catch (error) {{
            console.error('Error seeking custom audio:', error);
        }}
        
        // Reset seeking state after a short delay
        setTimeout(() => {{
            isCustomAudioSeeking = false;
        }}, 200);
    }}
    
    function onCustomAudioSeek(percentage) {{
        if (!customAudioElement) {{
            console.log('Custom audio element not found for seek');
            return;
        }}
        if (!customAudioElement.duration || customAudioElement.duration === Infinity) {{
            console.log('Audio duration not available for seek');
            return;
        }}
        
        const newTime = (percentage / 100) * customAudioElement.duration;
        console.log(`Seeking to ${{newTime.toFixed(2)}}s (${{percentage}}%)`);
        
        try {{
            customAudioElement.currentTime = newTime;
            // Update the current time display immediately for better UX
            document.getElementById('custom-audio-current-time').textContent = formatTime(newTime * 1000);
            
            // Update bottom player bar during seek
            if (currentPlayerBarPlatform === 'custom') {{
                updatePlayerBarProgress(newTime * 1000, customAudioElement.duration * 1000);
            }}
        }} catch (error) {{
            console.error('Error seeking custom audio:', error);
        }}
    }}
    
    function setCustomAudioVolume(volume) {{
        if (!customAudioElement) {{
            console.log('Custom audio element not found for volume');
            return;
        }}
        customAudioElement.volume = volume / 100;
        updateCustomAudioVolumeIcon(volume);
    }}
    
    function toggleCustomAudioMute() {{
        if (!customAudioElement) return;
        customAudioElement.muted = !customAudioElement.muted;
        const volumeSlider = document.getElementById('custom-audio-volume');
        updateCustomAudioVolumeIcon(customAudioElement.muted ? 0 : volumeSlider.value);
    }}
    
    function updateCustomAudioVolumeIcon(volume) {{
        const icon = document.getElementById('custom-audio-volume-icon');
        if (volume == 0 || customAudioElement?.muted) {{
            icon.className = 'fas fa-volume-mute';
        }} else if (volume < 50) {{
            icon.className = 'fas fa-volume-down';
        }} else {{
            icon.className = 'fas fa-volume-up';
        }}
    }}
    
    function updateCustomAudioDuration() {{
        if (!customAudioElement) return;
        const duration = customAudioElement.duration;
        document.getElementById('custom-audio-duration').textContent = formatTime(duration * 1000);
    }}
    
    function updateCustomAudioProgress() {{
        if (!customAudioElement || isCustomAudioSeeking) return;
        const currentTime = customAudioElement.currentTime;
        const duration = customAudioElement.duration;
        
        document.getElementById('custom-audio-current-time').textContent = formatTime(currentTime * 1000);
        
        if (duration && !isCustomAudioSeeking && duration > 0 && !isNaN(duration)) {{
            const progress = (currentTime / duration) * 100;
            document.getElementById('custom-audio-progress').value = progress;
            
            // Update bottom player bar progress (convert seconds to milliseconds)
            if (currentPlayerBarPlatform === 'custom') {{
                updatePlayerBarProgress(currentTime * 1000, duration * 1000);
            }}
        }}
    }}
    
    function startCustomAudioProgress() {{
        stopCustomAudioProgress();
        customAudioProgressInterval = setInterval(updateCustomAudioProgress, 1000);
    }}
    
    function stopCustomAudioProgress() {{
        if (customAudioProgressInterval) {{
            clearInterval(customAudioProgressInterval);
            customAudioProgressInterval = null;
        }}
    }}
    
    function onCustomAudioEnded() {{
        updateCustomAudioPlayButton(false);
        stopCustomAudioProgress();
        isCustomAudioSeeking = false;
        if (customAudioSeekTimeout) {{
            clearTimeout(customAudioSeekTimeout);
            customAudioSeekTimeout = null;
        }}
        document.getElementById('custom-audio-progress').value = 0;
        document.getElementById('custom-audio-current-time').textContent = '0:00';
        
        // Reset bottom player bar when song ends
        if (currentPlayerBarPlatform === 'custom') {{
            updatePlayerBarPlayButton(false);
            const progressSlider = document.getElementById('player-bar-progress');
            const currentTimeElement = document.getElementById('player-bar-current-time');
            if (progressSlider) progressSlider.value = 0;
            if (currentTimeElement) currentTimeElement.textContent = '0:00';
        }}
    }}
    
    function toggleCustomAudioPlayer() {{
        const playerContainer = document.getElementById('custom-audio-player-container');
        if (playerContainer) {{
            playerContainer.classList.add('hidden');
        }}
        
        if (customAudioElement) {{
            customAudioElement.pause();
            customAudioElement.src = '';
        }}
        
        stopCustomAudioProgress();
        updateCustomAudioPlayButton(false);
        isCustomAudioSeeking = false;
        if (customAudioSeekTimeout) {{
            clearTimeout(customAudioSeekTimeout);
            customAudioSeekTimeout = null;
        }}
    }}
    
    // Initialize custom audio player on page load
    document.addEventListener('DOMContentLoaded', initializeCustomAudioPlayer);
    
    // Dashboard Player Bar Functions
    let currentPlayerBarTrack = null;
    let currentPlayerBarPlatform = null;
    let currentPlayerBarRequestId = null;
    
    function showPlayerBar(trackName, artistName, platform, trackId, requestId = null) {{
        const playerBar = document.getElementById('dashboard-player-bar');
        const trackElement = document.getElementById('player-bar-track-name');
        const artistElement = document.getElementById('player-bar-artist-name');
        const iconElement = document.getElementById('player-bar-platform-icon');
        const icon = iconElement.querySelector('i');
        
        // Update track info
        trackElement.textContent = trackName;
        artistElement.textContent = artistName || 'Unknown Artist';
        currentPlayerBarTrack = {{ id: trackId, name: trackName, artist: artistName }};
        currentPlayerBarPlatform = platform;
        currentPlayerBarRequestId = requestId;
        
        // Update platform icon
        switch (platform) {{
            case 'spotify':
                icon.className = 'fab fa-spotify text-green-500';
                iconElement.className = 'w-10 h-10 rounded-lg bg-green-500/20 flex items-center justify-center';
                break;
            case 'youtube':
                icon.className = 'fab fa-youtube text-red-500';
                iconElement.className = 'w-10 h-10 rounded-lg bg-red-500/20 flex items-center justify-center';
                break;
            case 'custom':
                icon.className = 'fas fa-music text-purple-500';
                iconElement.className = 'w-10 h-10 rounded-lg bg-purple-500/20 flex items-center justify-center';
                break;
            default:
                icon.className = 'fas fa-music text-gray-400';
                iconElement.className = 'w-10 h-10 rounded-lg bg-gray-800 flex items-center justify-center';
        }}
        
        // Show player bar
        playerBar.classList.remove('hidden');
        updatePlayerBarPlayButton(true);
        
        // Send message to overlay if it exists
        sendMessageToOverlay({{
            type: 'player_update',
            action: 'play',
            trackName: trackName,
            artistName: artistName,
            platform: platform
        }});
    }}
    
    function hidePlayerBar() {{
        const playerBar = document.getElementById('dashboard-player-bar');
        playerBar.classList.add('hidden');
        currentPlayerBarTrack = null;
        currentPlayerBarPlatform = null;
        currentPlayerBarRequestId = null;
        
        // Send message to overlay
        sendMessageToOverlay({{
            type: 'player_update',
            action: 'stop'
        }});
    }}
    
    function updatePlayerBarPlayButton(isPlaying) {{
        const button = document.getElementById('player-bar-play-btn');
        const icon = button.querySelector('i');
        
        if (isPlaying) {{
            icon.className = 'fas fa-pause text-white';
        }} else {{
            icon.className = 'fas fa-play text-white';
        }}
        
        // Send message to overlay
        sendMessageToOverlay({{
            type: 'player_update',
            action: isPlaying ? 'resume' : 'pause'
        }});
    }}
    
    function togglePlayerBarPlayback() {{
        if (!currentPlayerBarPlatform) return;
        
        switch (currentPlayerBarPlatform) {{
            case 'spotify':
                toggleSpotifyPlayback();
                break;
            case 'youtube':
                toggleYouTubePlayback();
                break;
            case 'custom':
                toggleCustomAudioPlayback();
                break;
        }}
    }}
    
    function seekPlayer(seconds) {{
        if (!currentPlayerBarPlatform) return;
        
        switch (currentPlayerBarPlatform) {{
            case 'spotify':
                seekSpotify(seconds);
                break;
            case 'youtube':
                seekYouTube(seconds);
                break;
            case 'custom':
                seekCustomAudio(seconds);
                break;
        }}
    }}
    
    function onPlayerBarSeek(percentage) {{
        if (!currentPlayerBarPlatform) return;
        
        switch (currentPlayerBarPlatform) {{
            case 'spotify':
                onSpotifySeek(percentage);
                break;
            case 'youtube':
                onYouTubeSeek(percentage);
                break;
            case 'custom':
                onCustomAudioSeek(percentage);
                break;
        }}
    }}
    
    function setPlayerBarVolume(volume) {{
        if (!currentPlayerBarPlatform) return;
        
        // Update volume icon
        const icon = document.getElementById('player-bar-volume-icon');
        if (volume == 0) {{
            icon.className = 'fas fa-volume-mute text-gray-300';
        }} else if (volume < 50) {{
            icon.className = 'fas fa-volume-down text-gray-300';
        }} else {{
            icon.className = 'fas fa-volume-up text-gray-300';
        }}
        
        switch (currentPlayerBarPlatform) {{
            case 'spotify':
                setSpotifyVolume(volume);
                break;
            case 'youtube':
                setYouTubeVolume(volume);
                break;
            case 'custom':
                setCustomAudioVolume(volume);
                break;
        }}
    }}
    
    function togglePlayerBarMute() {{
        const volumeSlider = document.getElementById('player-bar-volume');
        const currentVolume = parseInt(volumeSlider.value);
        
        if (currentVolume > 0) {{
            volumeSlider.dataset.previousVolume = currentVolume;
            volumeSlider.value = 0;
            setPlayerBarVolume(0);
        }} else {{
            const previousVolume = volumeSlider.dataset.previousVolume || 50;
            volumeSlider.value = previousVolume;
            setPlayerBarVolume(previousVolume);
        }}
    }}
    
    function updatePlayerBarProgress(currentTime, duration) {{
        const progressSlider = document.getElementById('player-bar-progress');
        const currentTimeElement = document.getElementById('player-bar-current-time');
        const durationElement = document.getElementById('player-bar-duration');
        
        if (duration && duration > 0) {{
            const percentage = (currentTime / duration) * 100;
            progressSlider.value = percentage;
            
            currentTimeElement.textContent = formatTime(currentTime);
            durationElement.textContent = formatTime(duration);
            
            // Send progress to overlay
            sendMessageToOverlay({{
                type: 'player_update',
                action: 'progress',
                currentTime: currentTime,
                duration: duration
            }});
        }}
    }}
    
    async function markCurrentSongAsPlayed() {{
        if (!currentPlayerBarTrack || !currentPlayerBarPlatform) {{
            return;
        }}
        
        try {{
            let response;
            
            // If we have a request ID, use the complete endpoint
            if (currentPlayerBarRequestId) {{
                response = await fetch(`/api/requests/${{currentPlayerBarRequestId}}/complete`, {{
                    method: 'POST',
                    headers: {{
                        'Content-Type': 'application/json'
                    }}
                }});
            }} else {{
                // Otherwise, just add to played songs
                const songData = {{
                    track_id: currentPlayerBarTrack.id,
                    track_name: currentPlayerBarTrack.name,
                    artist_name: currentPlayerBarTrack.artist,
                    platform: currentPlayerBarPlatform,
                    duration_ms: 0,
                    requester_name: null,
                    tip_amount: 0
                }};
                
                response = await fetch('/api/played-songs', {{
                    method: 'POST',
                    headers: {{
                        'Content-Type': 'application/json'
                    }},
                    body: JSON.stringify(songData)
                }});
            }}
            
            if (response.ok) {{
                // Show success feedback
                const button = document.getElementById('mark-played-btn');
                const originalText = button.innerHTML;
                button.innerHTML = '<i class="fas fa-check mr-1"></i>Added!';
                button.classList.add('bg-green-600');
                
                setTimeout(() => {{
                    button.innerHTML = originalText;
                    button.classList.remove('bg-green-600');
                }}, 2000);
                
                // Refresh played songs list if we're on that tab
                if (document.querySelector('[data-tab="played-songs"]').classList.contains('active')) {{
                    loadPlayedSongs();
                }}
                
                // Refresh queue if we completed a request
                if (currentPlayerBarRequestId) {{
                    refreshQueue();
                }}
            }}
        }} catch (error) {{
            console.error('Failed to mark song as played:', error);
        }}
    }}
    
    function sendMessageToOverlay(message) {{
        // Send message to overlay iframe if it exists
        const overlayFrame = document.querySelector('iframe[src*="/overlay/"]');
        if (overlayFrame) {{
            overlayFrame.contentWindow.postMessage(message, '*');
        }}
    }}
    
    // Listen for messages from overlay
    window.addEventListener('message', function(event) {{
        if (event.data.type === 'overlay_toggle_playback') {{
            togglePlayerBarPlayback();
        }} else if (event.data.type === 'overlay_seek') {{
            onPlayerBarSeek(event.data.percentage);
        }} else if (event.data.type === 'overlay_volume') {{
            setPlayerBarVolume(event.data.volume);
        }}
    }});
    
    // Played Songs Functions
    document.addEventListener('DOMContentLoaded', function() {{
        const clearPlayedSongsBtn = document.getElementById('clear-played-songs-button');
        const refreshPlayedSongsBtn = document.getElementById('refresh-played-songs-button');
        
        if (clearPlayedSongsBtn) {{
            clearPlayedSongsBtn.addEventListener('click', clearAllPlayedSongs);
        }}
        if (refreshPlayedSongsBtn) {{
            refreshPlayedSongsBtn.addEventListener('click', loadPlayedSongs);
        }}
    }});
    
    async function loadPlayedSongs(offset = 0) {{
        try {{
            console.log('Loading played songs...');
            const response = await fetch(`/api/played-songs?limit=20&offset=${{offset}}`);
            console.log('Response status:', response.status);
            if (response.ok) {{
                const data = await response.json();
                console.log('Played songs data:', data);
                renderPlayedSongs(data.played_songs || [], offset === 0);
            }} else {{
                console.error('Failed response:', response.status, response.statusText);
            }}
        }} catch (error) {{
            console.error('Failed to load played songs:', error);
        }}
    }}
    
    function renderPlayedSongs(playedSongs, replace = true) {{
        const listContainer = document.getElementById('played-songs-list');
        console.log('Rendering played songs:', playedSongs.length, 'songs');
        
        if (!listContainer) {{
            console.error('played-songs-list container not found!');
            return;
        }}
        
        if (playedSongs.length === 0 && replace) {{
            listContainer.innerHTML = `
                <div class="text-center text-gray-400 py-8">
                    <i class="fas fa-history text-4xl mb-3 opacity-50"></i>
                    <p>No songs played yet</p>
                    <p class="text-sm">Songs will appear here after they're marked as played</p>
                </div>
            `;
            return;
        }}
        
        const songsHtml = playedSongs.map(song => {{
            const platformIcon = getPlatformIcon(song.platform);
            const platformColor = getPlatformColor(song.platform);
            const tipInfo = song.tip_amount > 0 ? `<span class="text-green-400 text-xs ml-2">$$${{(song.tip_amount / 100).toFixed(2)}}</span>` : '';
            const requesterInfo = song.requester_name ? `<span class="text-gray-500 text-xs"> • by ${{song.requester_name}}</span>` : '';
            
            return `
                <div class="flex items-center justify-between p-3 glass rounded-lg">
                    <div class="flex items-center space-x-3 flex-1">
                        <i class="${{platformIcon}} ${{platformColor}} text-lg"></i>
                        <div class="flex-1 min-w-0">
                            <div class="font-medium text-sm truncate">${{song.track_name}}</div>
                            <div class="text-xs text-gray-400 truncate">
                                ${{song.artist_name || 'Unknown Artist'}}
                                ${{requesterInfo}}
                                ${{tipInfo}}
                            </div>
                            <div class="text-xs text-gray-500">
                                Played ${{formatRelativeTime(song.played_at)}}
                                ${{song.duration_ms ? ' • ' + formatTime(song.duration_ms) : ''}}
                            </div>
                        </div>
                    </div>
                    <div class="flex items-center space-x-2">
                        <button onclick="replayFromHistory('${{song.track_id}}', '${{song.platform}}', '${{song.track_name}}', '${{song.artist_name || ''}}')" 
                                class="p-2 hover:bg-${{song.platform === 'spotify' ? 'green' : song.platform === 'youtube' ? 'red' : 'purple'}}-500/20 rounded-lg transition" title="Play Again">
                            <i class="fas fa-play ${{platformColor}}"></i>
                        </button>
                        <button onclick="deletePlayedSong('${{song.id}}')" 
                                class="p-2 hover:bg-red-500/20 rounded-lg transition" title="Remove">
                            <i class="fas fa-trash text-red-500"></i>
                        </button>
                    </div>
                </div>
            `;
        }}).join('');
        
        if (replace) {{
            listContainer.innerHTML = songsHtml;
        }} else {{
            listContainer.innerHTML += songsHtml;
        }}
    }}
    
    function formatTime(milliseconds) {{
        const totalSeconds = Math.floor(milliseconds / 1000);
        const hours = Math.floor(totalSeconds / 3600);
        const minutes = Math.floor((totalSeconds % 3600) / 60);
        const seconds = totalSeconds % 60;
        
        if (hours > 0) {{
            return `${{hours}}:${{minutes.toString().padStart(2, '0')}}:${{seconds.toString().padStart(2, '0')}}`;
        }} else {{
            return `${{minutes}}:${{seconds.toString().padStart(2, '0')}}`;
        }}
    }}
    
    function getPlatformIcon(platform) {{
        switch (platform) {{
            case 'spotify': return 'fab fa-spotify';
            case 'youtube': return 'fab fa-youtube';
            case 'custom': return 'fas fa-music';
            default: return 'fas fa-music';
        }}
    }}
    
    function getPlatformColor(platform) {{
        switch (platform) {{
            case 'spotify': return 'text-green-500';
            case 'youtube': return 'text-red-500';
            case 'custom': return 'text-purple-500';
            default: return 'text-gray-500';
        }}
    }}
    
    function formatRelativeTime(dateString) {{
        const date = new Date(dateString);
        const now = new Date();
        const diffMs = now - date;
        const diffHours = Math.floor(diffMs / (1000 * 60 * 60));
        const diffDays = Math.floor(diffHours / 24);
        
        if (diffDays > 0) {{
            return `${{diffDays}} day${{diffDays > 1 ? 's' : ''}} ago`;
        }} else if (diffHours > 0) {{
            return `${{diffHours}} hour${{diffHours > 1 ? 's' : ''}} ago`;
        }} else {{
            const diffMinutes = Math.floor(diffMs / (1000 * 60));
            return diffMinutes > 0 ? `${{diffMinutes}} minute${{diffMinutes > 1 ? 's' : ''}} ago` : 'Just now';
        }}
    }}
    
    async function replayFromHistory(trackId, platform, trackName, artistName) {{
        console.log('Replaying from history:', trackName, 'by', artistName);
        switch (platform) {{
            case 'spotify':
                await playSpotifyTrack(trackId, true); // skipHistory = true
                break;
            case 'youtube':
                await playYouTubeTrack(trackId, true); // skipHistory = true
                break;
            case 'custom':
                playCustomAudio(trackId, trackName, artistName, true); // skipHistory = true
                break;
        }}
    }}
    
    async function deletePlayedSong(songId) {{
        if (!confirm('Remove this song from played history?')) {{
            return;
        }}
        
        try {{
            const response = await fetch(`/api/played-songs/${{songId}}`, {{
                method: 'DELETE'
            }});
            
            if (response.ok) {{
                loadPlayedSongs();
            }} else {{
                console.error('Failed to delete played song');
            }}
        }} catch (error) {{
            console.error('Delete error:', error);
        }}
    }}
    
    async function clearAllPlayedSongs() {{
        if (!confirm('Clear all played songs history? This cannot be undone.')) {{
            return;
        }}
        
        try {{
            // We'll need to implement a clear all endpoint
            const response = await fetch('/api/played-songs/clear', {{
                method: 'POST'
            }});
            
            if (response.ok) {{
                loadPlayedSongs();
            }}
        }} catch (error) {{
            console.error('Clear all error:', error);
        }}
    }}
    
    // Custom Audio Upload Functions
    document.addEventListener('DOMContentLoaded', function() {{
        const uploadForm = document.getElementById('custom-audio-upload-form');
        if (uploadForm) {{
            uploadForm.addEventListener('submit', handleCustomAudioUpload);
        }}
        loadCustomAudioList();
    }});
    
    async function handleCustomAudioUpload(event) {{
        event.preventDefault();
        
        const fileInput = document.getElementById('audio-file');
        const titleInput = document.getElementById('audio-title');
        const artistInput = document.getElementById('audio-artist');
        const progressDiv = document.getElementById('upload-progress');
        const resultSpan = document.getElementById('upload-result');
        
        if (!fileInput.files[0]) {{
            showUploadResult('Please select a file to upload', 'error');
            return;
        }}
        
        if (!titleInput.value.trim()) {{
            showUploadResult('Please enter a title for the audio', 'error');
            return;
        }}
        
        const formData = new FormData();
        formData.append('file', fileInput.files[0]);
        formData.append('title', titleInput.value.trim());
        if (artistInput.value.trim()) {{
            formData.append('artist', artistInput.value.trim());
        }}
        
        // Show progress
        progressDiv.classList.remove('hidden');
        resultSpan.classList.add('hidden');
        
        try {{
            const response = await fetch('/api/audio/upload', {{
                method: 'POST',
                body: formData
            }});
            
            const data = await response.json();
            
            if (response.ok) {{
                showUploadResult('Audio uploaded successfully!', 'success');
                uploadForm.reset();
                loadCustomAudioList();
            }} else {{
                showUploadResult(data.detail || 'Upload failed', 'error');
            }}
        }} catch (error) {{
            console.error('Upload error:', error);
            showUploadResult('Upload failed. Please try again.', 'error');
        }} finally {{
            progressDiv.classList.add('hidden');
        }}
    }}
    
    function showUploadResult(message, type) {{
        const resultSpan = document.getElementById('upload-result');
        resultSpan.textContent = message;
        resultSpan.className = `text-sm ${{type === 'success' ? 'text-green-500' : 'text-red-500'}}`;
        resultSpan.classList.remove('hidden');
        
        setTimeout(() => {{
            resultSpan.classList.add('hidden');
        }}, 5000);
    }}
    
    async function loadCustomAudioList() {{
        try {{
            const response = await fetch('/api/audio/list');
            if (response.ok) {{
                const data = await response.json();
                renderCustomAudioList(data.audio_files || []);
            }}
        }} catch (error) {{
            console.error('Failed to load custom audio list:', error);
        }}
    }}
    
    function renderCustomAudioList(audioFiles) {{
        const listContainer = document.getElementById('custom-audio-list');
        
        if (audioFiles.length === 0) {{
            listContainer.innerHTML = `
                <div class="text-center text-gray-400 py-4">
                    <i class="fas fa-music text-2xl mb-2 opacity-50"></i>
                    <p>No custom audio files uploaded yet</p>
                </div>
            `;
            return;
        }}
        
        listContainer.innerHTML = audioFiles.map(audio => `
            <div class="flex items-center justify-between p-3 glass rounded-lg">
                <div class="flex items-center space-x-3">
                    <i class="fas fa-music text-purple-500"></i>
                    <div>
                        <div class="font-medium text-sm">${{audio.title}}</div>
                        <div class="text-xs text-gray-400">${{audio.artist || 'Unknown Artist'}} • ${{formatTime(audio.duration_ms)}} • ${{audio.file_format.toUpperCase()}}</div>
                    </div>
                </div>
                <div class="flex items-center space-x-2">
                    <button onclick="playCustomAudio('${{audio.id}}', '${{audio.title}}', '${{audio.artist || ''}}')" 
                            class="p-2 hover:bg-purple-500/20 rounded-lg transition" title="Play">
                        <i class="fas fa-play text-purple-500"></i>
                    </button>
                    <button onclick="deleteCustomAudio('${{audio.id}}')" 
                            class="p-2 hover:bg-red-500/20 rounded-lg transition" title="Delete">
                        <i class="fas fa-trash text-red-500"></i>
                    </button>
                </div>
            </div>
        `).join('');
    }}
    
    async function deleteCustomAudio(audioId) {{
        if (!confirm('Are you sure you want to delete this audio file?')) {{
            return;
        }}
        
        try {{
            const response = await fetch(`/api/audio/${{audioId}}`, {{
                method: 'DELETE'
            }});
            
            if (response.ok) {{
                loadCustomAudioList();
                showUploadResult('Audio file deleted successfully', 'success');
            }} else {{
                showUploadResult('Failed to delete audio file', 'error');
            }}
        }} catch (error) {{
            console.error('Delete error:', error);
            showUploadResult('Failed to delete audio file', 'error');
        }}
    }}
    
    </script>
</body>
</html>
"""
           

@app.post("/api/streamer/live")
async def toggle_live_status(
    request: Request,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """Toggle streamer live status"""
    try:
        data = await request.json()
        is_live = data.get('is_live', False)
        
        if DB_AVAILABLE and db:
            await db.execute(
                update(User).where(User.id == user['id']).values(is_live=is_live)
            )
            await db.commit()
        else:
            if user['id'] in memory_cache["users"]:
                memory_cache["users"][user['id']]["is_live"] = is_live
        
        return {
            "ok": True,
            "is_live": is_live,
            "message": f"You are now {'live' if is_live else 'offline'}"
        }
    except Exception as e:
        logger.error(f"Error toggling live status: {e}")
        raise HTTPException(status_code=500, detail="Failed to update live status")

@app.get("/api/streamer/queue")
async def get_queue_data(
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """Get real-time queue data for dashboard"""
    try:
        if DB_AVAILABLE and db:
            # Get pending requests
            result = await db.execute(
                select(SongRequest)
                .options(selectinload(SongRequest.submitter))
                .where(
                    and_(
                        SongRequest.streamer_id == user['id'],
                        SongRequest.status == 'pending'
                    )
                )
                .order_by(SongRequest.created_at.asc())
                .limit(50)
            )
            requests = result.scalars().all()
            
            # Get queue stats
            stats_result = await db.execute(
                select(
                    func.count(SongRequest.id).label('total'),
                    func.sum(func.cast(SongRequest.is_paid, Integer)).label('paid')
                ).where(
                    and_(
                        SongRequest.streamer_id == user['id'],
                        SongRequest.status == 'pending'
                    )
                )
            )
            stats = stats_result.first()
            
            return {
                "requests": [
                    {
                        "id": str(req.id),
                        "song_title": req.song_title,
                        "song_artist": req.song_artist,
                        "submitter_name": req.submitter.display_name if req.submitter else "Anonymous",
                        "submitter_avatar": req.submitter.avatar_url if req.submitter else None,
                        "is_paid": req.is_paid,
                        "tip_amount_cents": req.tip_amount_cents,
                        "created_at": req.created_at.isoformat(),
                        "platform": req.platform
                    } for req in requests
                ],
                "total": stats.total if stats else 0,
                "paid": stats.paid if stats else 0,
                "free": (stats.total - stats.paid) if stats else 0
            }
        else:
            # Fallback to memory cache
            requests = memory_cache.get("requests", {}).get(user['id'], [])
            return {
                "requests": requests,
                "total": len(requests),
                "paid": sum(1 for req in requests if req.get('is_paid')),
                "free": sum(1 for req in requests if not req.get('is_paid'))
            }
    except Exception as e:
        logger.error(f"Error fetching queue data: {e}")
        raise HTTPException(status_code=500, detail="Failed to fetch queue data")

@app.get("/api/streamer/analytics")
async def get_analytics_data(
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """Get analytics data for dashboard charts"""
    try:
        if DB_AVAILABLE and db:
            # Get analytics for the last 30 days
            thirty_days_ago = datetime.utcnow() - timedelta(days=30)
            
            result = await db.execute(
                select(StreamerAnalytics).where(
                    and_(
                        StreamerAnalytics.user_id == user['id'],
                        StreamerAnalytics.date >= thirty_days_ago
                    )
                ).order_by(StreamerAnalytics.date.desc())
            )
            analytics = result.scalars().all()
            
            # Prepare chart data
            daily_data = []
            for analytic in analytics[:7]:  # Last 7 days
                daily_data.append({
                    "date": analytic.date.strftime("%Y-%m-%d"),
                    "revenue": analytic.revenue_cents / 100,
                    "requests": analytic.total_requests,
                    "viewers": analytic.unique_requesters
                })
            
            # Calculate totals
            totals = {
                "revenue": sum(a.revenue_cents for a in analytics),
                "requests": sum(a.total_requests for a in analytics),
                "unique_viewers": len(set(a.unique_requesters for a in analytics)),
                "followers": sum(a.new_followers for a in analytics)
            }
            
            return {
                "daily": daily_data,
                "totals": totals,
                "revenue_chart": {
                    "labels": [item["date"] for item in daily_data],
                    "datasets": [{
                        "label": "Revenue ($)",
                        "data": [item["revenue"] for item in daily_data],
                        "borderColor": "rgb(34, 197, 94)",
                        "backgroundColor": "rgba(34, 197, 94, 0.1)"
                    }]
                },
                "requests_chart": {
                    "labels": [item["date"] for item in daily_data],
                    "datasets": [{
                        "label": "Requests",
                        "data": [item["requests"] for item in daily_data],
                        "backgroundColor": "rgba(59, 130, 246, 0.8)"
                    }]
                }
            }
        else:
            # Fallback mock data
            return {
                "daily": [],
                "totals": {"revenue": 0, "requests": 0, "unique_viewers": 0, "followers": 0},
                "revenue_chart": {"labels": [], "datasets": []},
                "requests_chart": {"labels": [], "datasets": []}
            }
    except Exception as e:
        logger.error(f"Error fetching analytics data: {e}")
        raise HTTPException(status_code=500, detail="Failed to fetch analytics data")

@app.post("/api/streamer/queue/{request_id}")
async def update_queue_item(
    request_id: str,
    request: Request,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """Update queue item (play, skip, delete)"""
    try:
        data = await request.json()
        action = data.get('action')
        
        if action not in ['play', 'skip', 'delete']:
            raise HTTPException(status_code=400, detail="Invalid action")
        
        if DB_AVAILABLE and db:
            # Get the request
            result = await db.execute(
                select(SongRequest).where(
                    and_(
                        SongRequest.id == UUID(request_id),
                        SongRequest.streamer_id == user['id']
                    )
                )
            )
            song_request = result.scalar_one_or_none()
            
            if not song_request:
                raise HTTPException(status_code=404, detail="Request not found")
            
            # Update based on action
            if action == 'play':
                song_request.status = 'playing'
                song_request.played_at = datetime.utcnow()
            elif action == 'skip':
                song_request.status = 'skipped'
                song_request.played_at = datetime.utcnow()
            elif action == 'delete':
                await db.delete(song_request)
                await db.commit()
                return {"ok": True, "message": "Request deleted"}
            
            await db.commit()
            return {"ok": True, "message": f"Request {action}ed successfully"}
        else:
            # Handle memory cache
            return {"ok": True, "message": f"Request {action}ed successfully"}
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid request ID")
    except Exception as e:
        logger.error(f"Error updating queue item: {e}")
        raise HTTPException(status_code=500, detail="Failed to update queue item")

@app.get("/api/streamer/online-users")
async def get_online_users(
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """Get currently online users for the streamer"""
    try:
        # For now, return mock data - in a real implementation, 
        # this would track WebSocket connections or recent activity
        online_users = []
        online_count = 0
        
        if DB_AVAILABLE and db:
            # Get users who have been active in the last 10 minutes
            recent_activity = datetime.utcnow() - timedelta(minutes=10)
            result = await db.execute(
                select(User).where(
                    User.last_seen >= recent_activity
                ).limit(20)
            )
            active_users = result.scalars().all()
            
            online_users = [
                {
                    "id": str(user.id),
                    "display_name": user.display_name,
                    "avatar_url": user.avatar_url,
                    "last_seen": user.last_seen.isoformat()
                } for user in active_users
            ]
            online_count = len(online_users)
        
        return {
            "count": online_count,
            "users": online_users
        }
    except Exception as e:
        logger.error(f"Error fetching online users: {e}")
        raise HTTPException(status_code=500, detail="Failed to fetch online users")

@app.get("/api/streamer/export/{export_type}")
async def export_data(
    export_type: str,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """Export data in CSV format"""
    try:
        if export_type not in ['analytics', 'financial', 'requests', 'users']:
            raise HTTPException(status_code=400, detail="Invalid export type")
        
        # Create CSV data based on export type
        csv_data = ""
        filename = f"{export_type}_export.csv"
        
        if export_type == 'analytics' and DB_AVAILABLE and db:
            # Export analytics data
            result = await db.execute(
                select(StreamerAnalytics).where(
                    StreamerAnalytics.user_id == user['id']
                ).order_by(StreamerAnalytics.date.desc()).limit(90)
            )
            analytics = result.scalars().all()
            
            csv_data = "Date,Revenue,Requests,Unique Viewers,New Followers\n"
            for analytic in analytics:
                csv_data += f"{analytic.date},{analytic.revenue_cents/100},{analytic.total_requests},{analytic.unique_requesters},{analytic.new_followers}\n"
        
        elif export_type == 'requests' and DB_AVAILABLE and db:
            # Export requests data
            result = await db.execute(
                select(SongRequest)
                .options(selectinload(SongRequest.submitter))
                .where(SongRequest.streamer_id == user['id'])
                .order_by(SongRequest.created_at.desc())
                .limit(1000)
            )
            requests = result.scalars().all()
            
            csv_data = "Date,Song,Artist,Submitter,Paid,Amount,Status\n"
            for req in requests:
                submitter_name = req.submitter.display_name if req.submitter else "Anonymous"
                csv_data += f"{req.created_at},{req.song_title},{req.song_artist},{submitter_name},{req.is_paid},{req.tip_amount_cents/100 if req.tip_amount_cents else 0},{req.status}\n"
        
        elif export_type == 'financial':
            # Export financial data
            csv_data = "Type,Description,Amount,Date\n"
            csv_data += f"Balance,Current Balance,${user.get('balance_cents', 0)/100},{datetime.utcnow().date()}\n"
            csv_data += f"Total Earned,Lifetime Earnings,${user.get('total_earned_cents', 0)/100},{datetime.utcnow().date()}\n"
        
        return Response(
            content=csv_data,
            media_type="text/csv",
            headers={"Content-Disposition": f"attachment; filename={filename}"}
        )
    except Exception as e:
        logger.error(f"Error exporting data: {e}")
        raise HTTPException(status_code=500, detail="Failed to export data")

@app.get("/viewer/dashboard", response_class=HTMLResponse)
async def viewer_dashboard(
    user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    live_streamers = []
    following_streamers = []
    request_history = []
    
    if DB_AVAILABLE and db:
        following_result = await db.execute(
            select(UserFollow).where(UserFollow.follower_id == user['id'])
            .options(selectinload(UserFollow.following_user))
        )
        following = following_result.scalars().all()
        
        for follow in following:
            streamer = follow.following_user
            twitch_status = await check_twitch_live_status(streamer.twitch_username) if streamer.twitch_username else {"is_live": False}
            
            following_streamers.append({
                "id": str(streamer.id),
                "username": streamer.username,
                "display_name": streamer.display_name,
                "avatar_url": streamer.avatar_url or f"https://api.dicebear.com/7.x/avataaars/svg?seed={streamer.username}",
                "is_live": twitch_status["is_live"],
                "viewer_count": twitch_status.get("viewer_count", 0),
                "stream_title": twitch_status.get("title", ""),
                "is_verified": streamer.is_verified,
                "is_partner": streamer.is_partner
            })
        
        live_result = await db.execute(
            select(User).where(
                and_(
                    User.role == "streamer",
                    User.is_live == True,
                    ~User.id.in_([f.following_id for f in following])
                )
            ).order_by(func.random()).limit(8)
        )
        live_streamers = [
            {
                "id": str(s.id),
                "username": s.username,
                "display_name": s.display_name,
                "avatar_url": s.avatar_url or f"https://api.dicebear.com/7.x/avataaars/svg?seed={s.username}",
                "bio": s.bio,
                "is_verified": s.is_verified,
                "is_partner": s.is_partner
            } for s in live_result.scalars().all()
        ]
        
        history_result = await db.execute(
            select(SongRequest).where(SongRequest.submitter_user_id == user['id'])
            .order_by(SongRequest.created_at.desc())
            .limit(10)
        )
        request_history = [
            {
                "track_name": r.track_name,
                "artist_name": r.artist_name,
                "streamer": r.streamer.display_name if r.streamer else "Unknown",
                "status": r.status,
                "amount": r.total_amount_cents,
                "date": r.created_at.isoformat()
            } for r in history_result.scalars().all()
        ]
    
    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Dashboard - streambeatz</title>
    <link rel="icon" type="image/x-icon" href="/favicon.ico">
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&display=swap');
        
        * {{ font-family: 'Inter', sans-serif; }}
        body {{ background: #0a0a0a; color: #ffffff; }}
        
        .glass {{
            background: rgba(255, 255, 255, 0.05);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1);
        }}
        
        .animated-gradient {{
            background: linear-gradient(-45deg, #ee7752, #e73c7e, #23a6d5, #23d5ab);
            background-size: 400% 400%;
            animation: gradient 15s ease infinite;
        }}
        
        @keyframes gradient {{
            0% {{ background-position: 0% 50%; }}
            50% {{ background-position: 100% 50%; }}
            100% {{ background-position: 0% 50%; }}
        }}
        
        .streamer-card {{
            transition: all 0.3s ease;
        }}
        
        .streamer-card:hover {{
            transform: translateY(-5px);
            box-shadow: 0 10px 30px rgba(139, 92, 246, 0.3);
        }}
        
        .live-badge {{
            animation: pulse 2s ease-in-out infinite;
        }}
        
        @keyframes pulse {{
            0%, 100% {{ opacity: 1; }}
            50% {{ opacity: 0.5; }}
        }}
        
        .achievement-card {{
            transition: all 0.3s ease;
        }}
        
        .achievement-card:hover {{
            transform: scale(1.05);
        }}
        
        .progress-bar {{
            transition: width 1s ease;
        }}
    </style>
</head>
<body>
    <nav class="glass fixed top-0 w-full z-50">
        <div class="container mx-auto px-6 py-4">
            <div class="flex items-center justify-between">
                <a href="/" class="flex items-center space-x-3">
                    <div class="w-10 h-10 animated-gradient rounded-lg flex items-center justify-center">
                        <i class="fas fa-music text-white"></i>
                    </div>
                    <span class="text-2xl font-bold">streambeatz</span>
                </a>
                
                <div class="flex items-center space-x-4">
                    <a href="/discover" class="hover:text-purple-400 transition">Discover</a>
                    <a href="/following" class="hover:text-purple-400 transition">Following</a>
                    <a href="/history" class="hover:text-purple-400 transition">History</a>
                    
                    <div class="relative">
                        <button id="notificationBtn" class="relative p-2 hover:bg-white/10 rounded-lg transition">
                            <i class="fas fa-bell text-xl"></i>
                            {f'<span id="notificationBadge" class="absolute -top-1 -right-1 w-3 h-3 bg-red-500 rounded-full"></span>' if user.get('unread_notifications', 0) > 0 else ''}
                        </button>
                        
                        <!-- Notification Dropdown -->
                        <div id="notificationDropdown" class="hidden absolute right-0 mt-2 w-80 bg-gray-900 border border-gray-700 rounded-xl shadow-2xl z-50">
                            <div class="p-4 border-b border-gray-700">
                                <div class="flex items-center justify-between">
                                    <h3 class="text-lg font-semibold">Notifications</h3>
                                    <button id="markAllReadBtn" class="text-sm text-purple-400 hover:text-purple-300 transition">
                                        Mark all read
                                    </button>
                                </div>
                            </div>
                            
                            <div id="notificationList" class="max-h-96 overflow-y-auto">
                                <div class="p-4 text-center text-gray-400">
                                    <i class="fas fa-bell text-2xl mb-2"></i>
                                    <p>Loading notifications...</p>
                                </div>
                            </div>
                            
                            <div class="p-3 border-t border-gray-700 text-center">
                                <button class="text-sm text-purple-400 hover:text-purple-300 transition">
                                    View all notifications
                                </button>
                            </div>
                        </div>
                    </div>
                    
                    <div class="flex items-center space-x-3 pl-4 border-l border-gray-700">
                        <img src="{user.get('avatar_url') or f"https://api.dicebear.com/7.x/avataaars/svg?seed={user['username']}"}" 
                             alt="{user['display_name']}" class="w-8 h-8 rounded-full">
                        <div>
                            <div class="text-sm font-medium">{user['display_name']}</div>
                            <div class="text-xs text-gray-400">Level {user.get('viewer_level', 1)}</div>
                        </div>
                    </div>

                    <!-- FIX: Added Logout Button -->
                    <button class="logout-button glass rounded-lg p-2 hover:bg-white/10 transition" title="Logout">
                        <i class="fas fa-sign-out-alt"></i>
                    </button>
                </div>
            </div>
        </div>
    </nav>
    
    <main class="pt-24 pb-12">
        <div class="container mx-auto px-6">
            <section class="mb-12">
                <div class="glass rounded-2xl p-8 mb-8">
                    <div class="flex items-center justify-between mb-6">
                        <div>
                            <h1 class="text-3xl font-bold mb-2">Welcome back, {user['display_name']}!</h1>
                            <p class="text-gray-400">Ready to discover some amazing music?</p>
                        </div>
                        <div class="text-center">
                            <div class="text-4xl font-bold text-purple-400">{user.get('viewer_xp', 0)}</div>
                            <div class="text-sm text-gray-400">Total XP</div>
                        </div>
                    </div>
                    
                    <div class="mb-6">
                        <div class="flex items-center justify-between text-sm mb-2">
                            <span>Level {user.get('viewer_level', 1)}</span>
                            <span>Level {user.get('viewer_level', 1) + 1}</span>
                        </div>
                        <div class="w-full bg-gray-800 rounded-full h-3">
                            <div class="progress-bar bg-purple-600 h-3 rounded-full" 
                                 style="width: {min(100, (user.get('viewer_xp', 0) % 1000) / 10)}%"></div>
                        </div>
                        <p class="text-xs text-gray-400 mt-2">{1000 - (user.get('viewer_xp', 0) % 1000)} XP to next level</p>
                    </div>
                    
                    <div class="grid grid-cols-2 md:grid-cols-4 gap-4">
                        <div class="glass rounded-lg p-4 text-center">
                            <i class="fas fa-music text-2xl text-purple-400 mb-2"></i>
                            <div class="text-2xl font-bold">{user.get('lifetime_requests_received', 0)}</div>
                            <div class="text-sm text-gray-400">Songs Requested</div>
                        </div>
                        <div class="glass rounded-lg p-4 text-center">
                            <i class="fas fa-heart text-2xl text-pink-400 mb-2"></i>
                            <div class="text-2xl font-bold">{len(following_streamers)}</div>
                            <div class="text-sm text-gray-400">Following</div>
                        </div>
                        <div class="glass rounded-lg p-4 text-center">
                            <i class="fas fa-dollar-sign text-2xl text-green-400 mb-2"></i>
                            <div class="text-2xl font-bold">${user.get('lifetime_tips_received', 0) / 100:.0f}</div>
                            <div class="text-sm text-gray-400">Total Tips</div>
                        </div>
                        <div class="glass rounded-lg p-4 text-center">
                            <i class="fas fa-trophy text-2xl text-yellow-400 mb-2"></i>
                            <div class="text-2xl font-bold">{len(user.get('achievements', []))}</div>
                            <div class="text-sm text-gray-400">Achievements</div>
                        </div>
                    </div>
                </div>
                
                {f'''
                <div class="mb-8">
                    <h2 class="text-2xl font-bold mb-4 flex items-center">
                        <i class="fas fa-heart text-red-500 mr-3"></i>
                        Your Followed Streamers
                    </h2>
                    <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
                        {''.join([f"""
                        <a href="/{streamer['username']}" class="streamer-card glass rounded-xl p-6 block">
                            <div class="flex items-start justify-between mb-4">
                                <div class="flex items-center space-x-3">
                                    <img src="{streamer['avatar_url']}" alt="{streamer['display_name']}" 
                                         class="w-12 h-12 rounded-full">
                                    <div>
                                        <h3 class="font-semibold flex items-center gap-2">
                                            {streamer['display_name']}
                                            {f'<i class="fas fa-crown text-purple-400 text-xs" title="Partner"></i>' if streamer['is_partner'] else ''}
                                            {f'<i class="fas fa-check-circle text-blue-400 text-xs" title="Verified"></i>' if streamer['is_verified'] and not streamer['is_partner'] else ''}
                                        </h3>
                                        <p class="text-sm text-gray-400">@{streamer['username']}</p>
                                    </div>
                                </div>
                            </div>
                            
                            {f'''
                            <div class="mb-4">
                                <div class="flex items-center justify-between">
                                    <span class="flex items-center text-sm text-green-500">
                                        <div class="w-2 h-2 bg-green-500 rounded-full mr-2 live-badge"></div>
                                        LIVE
                                    </span>
                                    <span class="text-sm text-gray-400">
                                        <i class="fas fa-eye mr-1"></i>{streamer['viewer_count']}
                                    </span>
                                </div>
                                <p class="text-sm text-gray-300 mt-2 line-clamp-2">{streamer.get('stream_title', 'Streaming now!')}</p>
                            </div>
                            ''' if streamer['is_live'] else '<div class="mb-4 text-center text-gray-500 py-4"><i class="fas fa-moon text-2xl mb-2"></i><p class="text-sm">Offline</p></div>'}
                            
                            <button class="w-full py-2 bg-purple-600 hover:bg-purple-700 rounded-lg text-sm font-medium transition">
                                {'Request Song' if streamer['is_live'] else 'View Profile'}
                            </button>
                        </a>
                        """ for streamer in following_streamers[:8]])}
                    </div>
                    {f'<div class="text-center mt-6"><a href="/following" class="text-purple-400 hover:text-purple-300">View all {len(following_streamers)} followed streamers <i class="fas fa-arrow-right ml-1"></i></a></div>' if len(following_streamers) > 8 else ''}
                </div>
                ''' if following_streamers else ''}
                
                <div class="mb-8">
                    <h2 class="text-2xl font-bold mb-4 flex items-center">
                        <div class="w-2 h-2 bg-red-500 rounded-full mr-3 live-badge"></div>
                        Discover Live Streamers
                    </h2>
                    <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-4">
                        {''.join([f'''
                        <div class="streamer-card glass rounded-xl p-6">
                            <div class="flex items-center space-x-3 mb-4">
                                <img src="{streamer['avatar_url']}" alt="{streamer['display_name']}" 
                                     class="w-12 h-12 rounded-full">
                                <div class="flex-1">
                                    <h3 class="font-semibold flex items-center gap-2">
                                        {streamer['display_name']}
                                        {f'<i class="fas fa-crown text-purple-400 text-xs" title="Partner"></i>' if streamer['is_partner'] else ''}
                                        {f'<i class="fas fa-check-circle text-blue-400 text-xs" title="Verified"></i>' if streamer['is_verified'] and not streamer['is_partner'] else ''}
                                    </h3>
                                    <p class="text-sm text-gray-400">@{streamer['username']}</p>
                                </div>
                            </div>
                            
                            <p class="text-sm text-gray-300 mb-4 line-clamp-2">
                                {streamer.get('bio', 'Streaming amazing music!')}
                            </p>
                            
                            <div class="flex gap-2">
                                <a href="/{streamer['username']}" 
                                   class="flex-1 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg text-sm font-medium transition text-center">
                                    Request Song
                                </a>
                                <button onclick="followStreamer('{streamer['id']}')"
                                        class="px-3 py-2 glass hover:bg-white/10 rounded-lg transition">
                                    <i class="fas fa-heart"></i>
                                </button>
                            </div>
                        </div>
                        ''' for streamer in live_streamers[:8]])}
                    </div>
                    <div class="text-center mt-6">
                        <a href="/discover" class="text-purple-400 hover:text-purple-300">
                            Discover more streamers <i class="fas fa-arrow-right ml-1"></i>
                        </a>
                    </div>
                </div>
                
                {f'''
                <div>
                    <h2 class="text-2xl font-bold mb-4">Recent Activity</h2>
                    <div class="glass rounded-xl overflow-hidden">
                        <table class="w-full">
                            <thead class="bg-white/5">
                                <tr>
                                    <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase tracking-wider">Song</th>
                                    <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase tracking-wider">Streamer</th>
                                    <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase tracking-wider">Status</th>
                                    <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase tracking-wider">Amount</th>
                                    <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase tracking-wider">Date</th>
                                </tr>
                            </thead>
                            <tbody class="divide-y divide-gray-800">
                                {''.join([f'''
                            <tr class="hover:bg-white/5 transition">
                                <td class="px-6 py-4 whitespace-nowrap">
                                    <div>
                                        <div class="text-sm font-medium">{req['track_name']}</div>
                                        <div class="text-xs text-gray-400">{req['artist_name']}</div>
                                    </div>
                                </td>
                                <td class="px-6 py-4 whitespace-nowrap text-sm">{req['streamer']}</td>
                                <td class="px-6 py-4 whitespace-nowrap">
                                    <span class="px-2 py-1 text-xs rounded-full {
                                        'bg-green-500/20 text-green-400' if req['status'] == 'played' else
                                        'bg-yellow-500/20 text-yellow-400' if req['status'] == 'pending' else
                                        'bg-red-500/20 text-red-400'
                                    }">
                                        {req['status'].title()}
                                    </span>
                                </td>
                                <td class="px-6 py-4 whitespace-nowrap text-sm">
                                    {'$' + str(req['amount'] / 100) if req['amount'] > 0 else 'Free'}
                                </td>
                                <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-400">
                                    {req['date'][:10]}
                                </td>
                            </tr>
                            ''' for req in request_history])}
                            </tbody>
                        </table>
                    </div>
                </div>
                ''' if request_history else ''}
            </section>
        </div>
    </main>
    
    <script>
        async function followStreamer(streamerId) {{
            try {{
                const response = await fetch('/api/users/' + streamerId + '/follow', {{
                    method: 'POST'
                }});
                
                if (response.ok) {{
                    location.reload();
                }}
            }} catch (error) {{
                console.error('Error following streamer:', error);
            }}
        }}

        // Logout functionality
        async function logout() {{
            try {{
                const response = await fetch('/api/auth/logout', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }}
                }});
                
                if (response.ok) {{
                    localStorage.clear();
                    sessionStorage.clear();
                    window.location.href = '/';
                }} else {{
                    throw new Error('Logout failed');
                }}
            }} catch (error) {{
                console.error('Error during logout:', error);
                alert('Failed to logout. Please try again.');
            }}
        }}

        // Notification system
        let notificationDropdownOpen = false;
        
        async function loadNotifications() {{
            try {{
                const response = await fetch('/api/notifications');
                if (response.ok) {{
                    const data = await response.json();
                    displayNotifications(data.notifications);
                    updateNotificationBadge(data.notifications);
                }}
            }} catch (error) {{
                console.error('Error loading notifications:', error);
            }}
        }}
        
        function displayNotifications(notifications) {{
            const listElement = document.getElementById('notificationList');
            
            if (notifications.length === 0) {{
                listElement.innerHTML = `
                    <div class="p-4 text-center text-gray-400">
                        <i class="fas fa-bell text-2xl mb-2"></i>
                        <p>No notifications yet</p>
                    </div>`;
                return;
            }}
            
            listElement.innerHTML = notifications.map(notification => `
                <div class="p-3 border-b border-gray-800 last:border-b-0 ${{!notification.is_read ? 'bg-purple-900/20' : ''}} hover:bg-gray-800/50 transition cursor-pointer" 
                     onclick="markAsRead('${{notification.id}}')">
                    <div class="flex items-start gap-3">
                        <div class="flex-shrink-0 mt-1">
                            ${{getNotificationIcon(notification.type)}}
                        </div>
                        <div class="flex-1 min-w-0">
                            <p class="text-sm font-medium text-white">${{notification.title}}</p>
                            <p class="text-xs text-gray-400 mt-1">${{notification.message}}</p>
                            <p class="text-xs text-gray-500 mt-2">${{formatDate(notification.created_at)}}</p>
                        </div>
                        ${{!notification.is_read ? '<div class="w-2 h-2 bg-purple-500 rounded-full flex-shrink-0 mt-2"></div>' : ''}}
                    </div>
                </div>
            `).join('');
        }}
        
        function getNotificationIcon(type) {{
            const icons = {{
                'info': '<i class="fas fa-info-circle text-blue-400"></i>',
                'success': '<i class="fas fa-check-circle text-green-400"></i>',
                'warning': '<i class="fas fa-exclamation-triangle text-yellow-400"></i>',
                'error': '<i class="fas fa-times-circle text-red-400"></i>',
                'financial': '<i class="fas fa-dollar-sign text-green-400"></i>',
                'social': '<i class="fas fa-users text-purple-400"></i>',
                'achievement': '<i class="fas fa-trophy text-yellow-400"></i>'
            }};
            return icons[type] || icons['info'];
        }}
        
        function formatDate(dateStr) {{
            const date = new Date(dateStr);
            const now = new Date();
            const diff = now - date;
            
            if (diff < 60000) return 'Just now';
            if (diff < 3600000) return `${{Math.floor(diff / 60000)}}m ago`;
            if (diff < 86400000) return `${{Math.floor(diff / 3600000)}}h ago`;
            return `${{Math.floor(diff / 86400000)}}d ago`;
        }}
        
        function updateNotificationBadge(notifications) {{
            const badge = document.getElementById('notificationBadge');
            const unreadCount = notifications.filter(n => !n.is_read).length;
            
            if (unreadCount > 0) {{
                if (!badge) {{
                    const notificationBtn = document.getElementById('notificationBtn');
                    notificationBtn.innerHTML += '<span id="notificationBadge" class="absolute -top-1 -right-1 w-3 h-3 bg-red-500 rounded-full"></span>';
                }}
            }} else {{
                if (badge) {{
                    badge.remove();
                }}
            }}
        }}
        
        function toggleNotificationDropdown() {{
            const dropdown = document.getElementById('notificationDropdown');
            notificationDropdownOpen = !notificationDropdownOpen;
            
            if (notificationDropdownOpen) {{
                dropdown.classList.remove('hidden');
                loadNotifications();
            }} else {{
                dropdown.classList.add('hidden');
            }}
        }}
        
        async function markAsRead(notificationId) {{
            try {{
                const response = await fetch(`/api/notifications/${{notificationId}}/read`, {{
                    method: 'POST'
                }});
                if (response.ok) {{
                    loadNotifications();
                }}
            }} catch (error) {{
                console.error('Error marking notification as read:', error);
            }}
        }}
        
        async function markAllAsRead() {{
            try {{
                const response = await fetch('/api/notifications');
                if (response.ok) {{
                    const data = await response.json();
                    const unreadNotifications = data.notifications.filter(n => !n.is_read);
                    
                    for (const notification of unreadNotifications) {{
                        await markAsRead(notification.id);
                    }}
                    
                    loadNotifications();
                }}
            }} catch (error) {{
                console.error('Error marking all notifications as read:', error);
            }}
        }}
        
        document.addEventListener('DOMContentLoaded', function() {{
            // FIX: Add event listener for the new logout button
            const logoutButton = document.querySelector('.logout-button');
            if (logoutButton) {{
                logoutButton.addEventListener('click', logout);
            }}
            
            const notificationBtn = document.getElementById('notificationBtn');
            const markAllReadBtn = document.getElementById('markAllReadBtn');
            
            if (notificationBtn) {{
                notificationBtn.addEventListener('click', toggleNotificationDropdown);
            }}
            
            if (markAllReadBtn) {{
                markAllReadBtn.addEventListener('click', markAllAsRead);
            }}
            
            document.addEventListener('click', function(event) {{
                const dropdown = document.getElementById('notificationDropdown');
                const btn = document.getElementById('notificationBtn');
                
                if (dropdown && !dropdown.contains(event.target) && !btn.contains(event.target)) {{
                    dropdown.classList.add('hidden');
                    notificationDropdownOpen = false;
                }}
            }});
            
            loadNotifications();
        }});
    </script>
</body>
</html>
"""

# Information Pages Routes
@app.get("/features", response_class=HTMLResponse)
async def features_page():
    content = site_info.get_page_content("features")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "features")

@app.get("/pricing", response_class=HTMLResponse)
async def pricing_page():
    content = site_info.get_page_content("pricing")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "pricing")

@app.get("/api-docs", response_class=HTMLResponse)
async def api_docs_page():
    content = site_info.get_page_content("api-docs")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "api")

@app.get("/changelog", response_class=HTMLResponse)
async def changelog_page():
    content = site_info.get_page_content("changelog")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "changelog")

@app.get("/about", response_class=HTMLResponse)
async def about_page():
    content = site_info.get_page_content("about")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "about")

@app.get("/blog", response_class=HTMLResponse)
async def blog_page():
    content = site_info.get_page_content("blog")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "blog")

@app.get("/careers", response_class=HTMLResponse)
async def careers_page():
    content = site_info.get_page_content("careers")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "careers")

@app.get("/contact", response_class=HTMLResponse)
async def contact_page():
    content = site_info.get_page_content("contact")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "contact")

@app.get("/privacy", response_class=HTMLResponse)
async def privacy_page():
    content = site_info.get_page_content("privacy")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "privacy")

@app.get("/terms", response_class=HTMLResponse)
async def terms_page():
    content = site_info.get_page_content("terms")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "terms")

@app.get("/dmca", response_class=HTMLResponse)
async def dmca_page():
    content = site_info.get_page_content("dmca")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "dmca")

@app.get("/cookies", response_class=HTMLResponse)
async def cookie_page():
    content = site_info.get_page_content("cookies")
    if not content:
        raise HTTPException(status_code=404, detail="Page not found")
    
    return render_info_page(content, "cookies")

def render_info_page(content: dict, page_type: str) -> str:
    """Render an information page with consistent styling"""
    
    # Generate content based on page type
    if page_type == "features":
        sections_html = ""
        for section_key, section in content["sections"].items():
            items_html = "".join([f'<li class="flex items-start"><i class="fas fa-check text-green-500 mr-3 mt-1"></i><span>{item}</span></li>' for item in section["items"]])
            sections_html += f'''
            <div class="glass rounded-xl p-8 hover-lift">
                <h3 class="text-2xl font-bold mb-4">{section["title"]}</h3>
                <ul class="space-y-3 text-gray-300">
                    {items_html}
                </ul>
            </div>
            '''
        main_content = f'<div class="grid grid-cols-1 md:grid-cols-2 gap-4 sm:gap-6 md:gap-8">{sections_html}</div>'
    
    elif page_type == "pricing":
        main_content = f'''
        <div class="space-y-8 sm:space-y-12">
            <div class="grid grid-cols-1 md:grid-cols-2 gap-6 sm:gap-8 max-w-4xl mx-auto">
                <div class="glass rounded-xl p-6 sm:p-8">
                    <h3 class="text-xl sm:text-2xl font-bold mb-4">{content["free_tier"]["name"]}</h3>
                    <div class="text-2xl sm:text-3xl font-bold mb-6">{content["free_tier"]["price"]}</div>
                    <ul class="space-y-3">
                        {"".join([f'<li class="flex items-start"><i class="fas fa-check text-green-500 mr-3 mt-1"></i><span class="text-sm sm:text-base">{feature}</span></li>' for feature in content["free_tier"]["features"]])}
                    </ul>
                </div>
                <div class="glass rounded-xl p-6 sm:p-8 border-2 border-purple-500">
                    <h3 class="text-xl sm:text-2xl font-bold mb-4">{content["tip_system"]["title"]}</h3>
                    <p class="text-gray-400 mb-4 text-sm sm:text-base">{content["tip_system"]["description"]}</p>
                    <ul class="space-y-3">
                        {"".join([f'<li class="flex items-start"><i class="fas fa-check text-green-500 mr-3 mt-1"></i><span class="text-sm sm:text-base">{feature}</span></li>' for feature in content["tip_system"]["features"]])}
                    </ul>
                </div>
            </div>
            <div class="glass rounded-xl p-6 sm:p-8 max-w-2xl mx-auto text-center">
                <h3 class="text-xl sm:text-2xl font-bold mb-4 sm:mb-6">{content["revenue_share"]["title"]}</h3>
                <div class="grid grid-cols-3 gap-2 sm:gap-4">
                    <div>
                        <div class="text-2xl sm:text-3xl font-bold text-green-400">{content["revenue_share"]["breakdown"]["streamer"]}</div>
                        <div class="text-gray-400 text-sm sm:text-base">Streamer</div>
                    </div>
                    <div>
                        <div class="text-2xl sm:text-3xl font-bold text-purple-400">{content["revenue_share"]["breakdown"]["platform"]}</div>
                        <div class="text-gray-400 text-sm sm:text-base">Platform</div>
                    </div>
                    <div>
                        <div class="text-2xl sm:text-3xl font-bold text-blue-400">{content["revenue_share"]["breakdown"]["payment_processing"]}</div>
                        <div class="text-gray-400 text-sm sm:text-base">Processing</div>
                    </div>
                </div>
            </div>
        </div>
        '''
    
    elif page_type == "api":
        endpoints_html = ""
        for endpoint in content["sections"]["endpoints"]["items"]:
            endpoints_html += f'''
            <div class="glass rounded-lg p-4">
                <div class="flex flex-col sm:flex-row sm:items-center gap-2 sm:gap-3 mb-2">
                    <span class="px-3 py-1 bg-purple-600/20 text-purple-400 rounded text-sm font-mono w-fit">{endpoint["method"]}</span>
                    <code class="text-gray-300 text-sm break-all">{endpoint["path"]}</code>
                </div>
                <p class="text-gray-400 text-sm">{endpoint["description"]}</p>
            </div>
            '''
        
        main_content = f'''
        <div class="space-y-6 sm:space-y-8">
            <div class="glass rounded-xl p-6 sm:p-8">
                <h3 class="text-xl sm:text-2xl font-bold mb-4">{content["sections"]["authentication"]["title"]}</h3>
                <p class="text-gray-300 text-sm sm:text-base">{content["sections"]["authentication"]["content"]}</p>
            </div>
            <div class="glass rounded-xl p-6 sm:p-8">
                <h3 class="text-xl sm:text-2xl font-bold mb-4">{content["sections"]["endpoints"]["title"]}</h3>
                <div class="space-y-4">
                    {endpoints_html}
                </div>
            </div>
            <div class="glass rounded-xl p-6 sm:p-8">
                <h3 class="text-xl sm:text-2xl font-bold mb-4">{content["sections"]["rate_limits"]["title"]}</h3>
                <p class="text-gray-300 text-sm sm:text-base">{content["sections"]["rate_limits"]["content"]}</p>
            </div>
        </div>
        '''
    
    elif page_type == "changelog":
        versions_html = ""
        for version in content["versions"]:
            changes_html = "".join([f'<li class="flex items-start"><i class="fas fa-circle text-xs text-purple-400 mr-3 mt-2 flex-shrink-0"></i><span class="text-sm sm:text-base">{change}</span></li>' for change in version["changes"]])
            versions_html += f'''
            <div class="glass rounded-xl p-6 sm:p-8 mb-6">
                <div class="flex flex-col sm:flex-row sm:items-center sm:justify-between mb-4 gap-2">
                    <h3 class="text-xl sm:text-2xl font-bold">Version {version["version"]}</h3>
                    <span class="text-gray-400 text-sm sm:text-base">{version["date"]}</span>
                </div>
                <ul class="space-y-2 text-gray-300">
                    {changes_html}
                </ul>
            </div>
            '''
        main_content = f'<div class="max-w-4xl mx-auto">{versions_html}</div>'
    
    elif page_type == "about":
        values_html = ""
        for value in content["values"]:
            values_html += f'''
            <div class="glass rounded-xl p-6 text-center">
                <h4 class="text-lg sm:text-xl font-bold mb-2">{value["title"]}</h4>
                <p class="text-gray-400 text-sm sm:text-base">{value["description"]}</p>
            </div>
            '''
        
        main_content = f'''
        <div class="max-w-4xl mx-auto space-y-6 sm:space-y-8">
            <div class="glass rounded-xl p-6 sm:p-8">
                <h3 class="text-xl sm:text-2xl font-bold mb-4">{content["mission"]}</h3>
                <div class="text-gray-300 whitespace-pre-line text-sm sm:text-base leading-relaxed">{content["description"]}</div>
            </div>
            <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-4 sm:gap-6">
                {values_html}
            </div>
        </div>
        '''
    
    elif page_type == "blog":
        posts_html = ""
        for post in content["posts"]:
            tags_html = "".join([f'<span class="px-2 py-1 bg-purple-600/20 text-purple-400 rounded text-xs">{tag}</span>' for tag in post["tags"]])
            posts_html += f'''
            <div class="glass rounded-xl p-6 hover-lift cursor-pointer">
                <div class="text-xs sm:text-sm text-gray-400 mb-2">{post["date"]}</div>
                <h3 class="text-lg sm:text-xl font-bold mb-2 leading-tight">{post["title"]}</h3>
                <p class="text-gray-400 mb-4 text-sm sm:text-base leading-relaxed">{post["excerpt"]}</p>
                <div class="flex flex-wrap gap-2">{tags_html}</div>
            </div>
            '''
        main_content = f'<div class="grid grid-cols-1 md:grid-cols-2 gap-4 sm:gap-6 max-w-4xl mx-auto">{posts_html}</div>'
    
    elif page_type == "careers":
        openings_html = ""
        for opening in content["openings"]:
            openings_html += f'''
            <div class="glass rounded-xl p-6">
                <h4 class="text-lg sm:text-xl font-bold mb-2">{opening["title"]}</h4>
                <div class="flex flex-col sm:flex-row gap-2 sm:gap-4 text-sm text-gray-400 mb-3">
                    <span><i class="fas fa-map-marker-alt mr-1"></i>{opening["location"]}</span>
                    <span><i class="fas fa-clock mr-1"></i>{opening["type"]}</span>
                </div>
                <p class="text-gray-300 mb-4 text-sm sm:text-base">{opening["description"]}</p>
                <button class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition text-sm sm:text-base">Apply Now</button>
            </div>
            '''
        
        benefits_html = "".join([f'<li class="flex items-start"><i class="fas fa-check text-green-500 mr-3 mt-1 flex-shrink-0"></i><span class="text-sm sm:text-base">{benefit}</span></li>' for benefit in content["benefits"]])
        
        main_content = f'''
        <div class="max-w-4xl mx-auto space-y-6 sm:space-y-8">
            <div class="text-center mb-6 sm:mb-8">
                <p class="text-lg sm:text-xl text-gray-300">{content["description"]}</p>
            </div>
            <div class="space-y-4 sm:space-y-6">
                {openings_html}
            </div>
            <div class="glass rounded-xl p-6 sm:p-8">
                <h3 class="text-xl sm:text-2xl font-bold mb-4">Benefits</h3>
                <ul class="grid grid-cols-1 md:grid-cols-2 gap-3">
                    {benefits_html}
                </ul>
            </div>
        </div>
        '''
    
    elif page_type == "contact":
        channels_html = ""
        for key, channel in content["channels"].items():
            channels_html += f'''
            <div class="glass rounded-xl p-6">
                <h4 class="text-lg sm:text-xl font-bold mb-3">{channel["title"]}</h4>
                <p class="text-gray-400 mb-2 text-sm sm:text-base">{channel.get("note", "")}</p>
                <a href="mailto:{channel["email"]}" class="text-purple-400 hover:text-purple-300 break-all text-sm sm:text-base">{channel["email"]}</a>
                <p class="text-xs sm:text-sm text-gray-500 mt-2">Response time: {channel["response_time"]}</p>
            </div>
            '''
        
        main_content = f'''
        <div class="max-w-4xl mx-auto">
            <p class="text-lg sm:text-xl text-gray-300 text-center mb-6 sm:mb-8">{content["description"]}</p>
            <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-4 sm:gap-6">
                {channels_html}
            </div>
        </div>
        '''
    
    elif page_type in ["privacy", "terms", "dmca", "cookies"]:
        sections_html = ""
        for key, section in content["sections"].items():
            if isinstance(section, dict) and "content" in section:
                sections_html += f'''
                <div class="glass rounded-xl p-6 sm:p-8 mb-6">
                    <h3 class="text-xl sm:text-2xl font-bold mb-4">{section["title"]}</h3>
                    <div class="text-gray-300 whitespace-pre-line text-sm sm:text-base leading-relaxed">{section["content"]}</div>
                </div>
                '''
            elif isinstance(section, dict) and "items" in section:
                items_html = ""
                for item in section["items"]:
                    items_html += f'''
                    <div class="mb-4 p-4 bg-gray-900/50 rounded-lg">
                        <div class="font-semibold mb-1 text-sm sm:text-base">{item["name"]}</div>
                        <div class="text-gray-400 text-xs sm:text-sm">{item["purpose"]}</div>
                        <div class="text-gray-500 text-xs mt-1">Duration: {item["duration"]}</div>
                    </div>
                    '''
                sections_html += f'''
                <div class="glass rounded-xl p-6 sm:p-8 mb-6">
                    <h3 class="text-xl sm:text-2xl font-bold mb-4">{section["title"]}</h3>
                    {items_html}
                </div>
                '''
        
        last_updated = content.get("last_updated", "")
        if last_updated:
            last_updated_html = f'<p class="text-gray-400 text-sm mb-6">Last updated: {last_updated}</p>'
        else:
            last_updated_html = ""
        
        # Add agent info for DMCA
        agent_html = ""
        if page_type == "dmca" and "agent" in content:
            agent = content["agent"]
            agent_html = f'''
            <div class="glass rounded-xl p-6 sm:p-8 mt-6">
                <h3 class="text-xl sm:text-2xl font-bold mb-4">DMCA Agent</h3>
                <p class="text-gray-300 text-sm sm:text-base mb-1">{agent["name"]}</p>
                <p class="text-gray-300 text-sm sm:text-base mb-1 break-all">{agent["email"]}</p>
                <p class="text-gray-300 text-sm sm:text-base">{agent["address"]}</p>
            </div>
            '''
        
        main_content = f'''
        <div class="max-w-4xl mx-auto">
            {last_updated_html}
            {sections_html}
            {agent_html}
        </div>
        '''
    
    else:
        main_content = '<p class="text-gray-400">Content not available</p>'
    
    return f'''
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>{content["title"]} - streambeatz</title>
        <link rel="icon" type="image/x-icon" href="/favicon.ico">
        <meta name="description" content="{content.get("description", "")}">
        <script src="https://cdn.tailwindcss.com"></script>
        <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
        <style>
            @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800;900&display=swap');
            * {{ font-family: 'Inter', sans-serif; }}
            body {{ background: #0a0a0a; }}
            .glass {{ background: rgba(255, 255, 255, 0.05); backdrop-filter: blur(10px); border: 1px solid rgba(255, 255, 255, 0.1); }}
            .hover-lift {{ transition: transform 0.3s; }}
            .hover-lift:hover {{ transform: translateY(-2px); }}
        </style>
    </head>
    <body class="text-white">
        <nav class="glass sticky top-0 z-50 py-4">
            <div class="container mx-auto px-4 sm:px-6">
                <div class="flex items-center justify-between">
                    <a href="/" class="flex items-center gap-2 sm:gap-3">
                        <div class="w-8 h-8 sm:w-10 sm:h-10 bg-gradient-to-br from-purple-600 to-pink-600 rounded-xl flex items-center justify-center">
                            <i class="fas fa-music text-white text-sm sm:text-base"></i>
                        </div>
                        <span class="text-lg sm:text-xl font-bold">streambeatz</span>
                    </a>
                    
                    <!-- Desktop Navigation -->
                    <div class="hidden md:flex items-center gap-6">
                        <a href="/features" class="hover:text-purple-400 transition">Features</a>
                        <a href="/pricing" class="hover:text-purple-400 transition">Pricing</a>
                        <a href="/about" class="hover:text-purple-400 transition">About</a>
                        <a href="/login" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition">Login</a>
                    </div>
                    
                    <!-- Mobile Hamburger Menu -->
                    <button class="md:hidden p-2 rounded-lg hover:bg-white/10 transition" onclick="document.getElementById('sidebar').classList.toggle('open'); document.getElementById('mobileBackdrop').classList.toggle('active');">
                        <i class="fas fa-bars text-xl"></i>
                    </button>
                </div>
                
                <!-- Mobile Navigation Menu -->
                <div id="mobileMenu" class="hidden md:hidden mt-4 py-4 border-t border-gray-700">
                    <div class="flex flex-col space-y-4">
                        <a href="/features" class="block py-2 px-4 hover:text-purple-400 hover:bg-white/5 rounded-lg transition">Features</a>
                        <a href="/pricing" class="block py-2 px-4 hover:text-purple-400 hover:bg-white/5 rounded-lg transition">Pricing</a>
                        <a href="/about" class="block py-2 px-4 hover:text-purple-400 hover:bg-white/5 rounded-lg transition">About</a>
                        <a href="/login" class="block py-2 px-4 bg-purple-600 hover:bg-purple-700 rounded-lg transition text-center">Login</a>
                    </div>
                </div>
            </div>
        </nav>
        
        <main class="container mx-auto px-4 sm:px-6 py-12 sm:py-20">
            <div class="text-center mb-8 sm:mb-12">
                <h1 class="text-3xl sm:text-4xl md:text-5xl font-bold mb-4">{content["title"]}</h1>
                {"<p class='text-lg sm:text-xl text-gray-400'>" + content.get("description", "") + "</p>" if content.get("description") else ""}
            </div>
            
            {main_content}
        </main>
        
        <footer class="py-8 sm:py-12 border-t border-gray-800 mt-12 sm:mt-20">
            <div class="container mx-auto px-4 sm:px-6">
                <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-6 sm:gap-8">
                    <div class="sm:col-span-2 lg:col-span-1">
                        <div class="flex items-center gap-2 sm:gap-3 mb-4">
                            <div class="w-8 h-8 sm:w-10 sm:h-10 bg-gradient-to-br from-purple-600 to-pink-600 rounded-xl flex items-center justify-center">
                                <i class="fas fa-music text-white text-sm sm:text-base"></i>
                            </div>
                            <span class="text-lg sm:text-xl font-bold">streambeatz</span>
                        </div>
                        <p class="text-gray-400 text-sm sm:text-base">The secure song request platform for live streamers.</p>
                    </div>
                    
                    <div>
                        <h4 class="font-semibold mb-3 sm:mb-4 text-sm sm:text-base">Product</h4>
                        <ul class="space-y-2 text-gray-400">
                            <li><a href="/features" class="hover:text-purple-400 transition text-sm sm:text-base">Features</a></li>
                            <li><a href="/pricing" class="hover:text-purple-400 transition text-sm sm:text-base">Pricing</a></li>
                            <li><a href="/api-docs" class="hover:text-purple-400 transition text-sm sm:text-base">API Docs</a></li>
                            <li><a href="/changelog" class="hover:text-purple-400 transition text-sm sm:text-base">Changelog</a></li>
                        </ul>
                    </div>
                    
                    <div>
                        <h4 class="font-semibold mb-3 sm:mb-4 text-sm sm:text-base">Company</h4>
                        <ul class="space-y-2 text-gray-400">
                            <li><a href="/about" class="hover:text-purple-400 transition text-sm sm:text-base">About</a></li>
                            <li><a href="/blog" class="hover:text-purple-400 transition text-sm sm:text-base">Blog</a></li>
                            <li><a href="/careers" class="hover:text-purple-400 transition text-sm sm:text-base">Careers</a></li>
                            <li><a href="/contact" class="hover:text-purple-400 transition text-sm sm:text-base">Contact</a></li>
                        </ul>
                    </div>
                    
                    <div class="sm:col-span-2 lg:col-span-1">
                        <h4 class="font-semibold mb-3 sm:mb-4 text-sm sm:text-base">Legal</h4>
                        <ul class="space-y-2 text-gray-400">
                            <li><a href="/privacy" class="hover:text-purple-400 transition text-sm sm:text-base">Privacy Policy</a></li>
                            <li><a href="/terms" class="hover:text-purple-400 transition text-sm sm:text-base">Terms of Service</a></li>
                            <li><a href="/dmca" class="hover:text-purple-400 transition text-sm sm:text-base">DMCA Policy</a></li>
                            <li><a href="/cookies" class="hover:text-purple-400 transition text-sm sm:text-base">Cookie Policy</a></li>
                        </ul>
                    </div>
                </div>
                
                <div class="mt-6 sm:mt-8 pt-6 sm:pt-8 border-t border-gray-800 text-center text-gray-500">
                    <p class="text-sm sm:text-base">&copy; 2025 streambeatz. All rights reserved.</p>
                </div>
            </div>
        </footer>
        
        <script>
            function toggleMobileMenu() {{
                const menu = document.getElementById('mobileMenu');
                const button = event.target.closest('button');
                const icon = button.querySelector('i');
                
                if (menu.classList.contains('hidden')) {{
                    menu.classList.remove('hidden');
                    icon.classList.remove('fa-bars');
                    icon.classList.add('fa-times');
                }} else {{
                    menu.classList.add('hidden');
                    icon.classList.remove('fa-times');
                    icon.classList.add('fa-bars');
                }}
            }}
            
            // Close mobile menu when clicking outside
            document.addEventListener('click', function(event) {{
                const menu = document.getElementById('mobileMenu');
                const button = document.querySelector('[onclick="document.getElementById('sidebar').classList.toggle('open'); document.getElementById('mobileBackdrop').classList.toggle('active');"]');
                
                if (!menu.contains(event.target) && !button.contains(event.target)) {{
                    menu.classList.add('hidden');
                    const icon = button.querySelector('i');
                    icon.classList.remove('fa-times');
                    icon.classList.add('fa-bars');
                }}
            }});
        </script>
    </body>
    </html>
    '''

# Admin routes - positioned before catch-all route
@app.get("/admin/login", response_class=HTMLResponse)
async def admin_login_page():
    return """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Admin Login - streambeatz</title>
    <link rel="icon" type="image/x-icon" href="/favicon.ico">
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
    <style>
        body { background: #0a0a0a; color: #ffffff; }
        .glass {
            background: rgba(255, 255, 255, 0.05);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1);
        }
    </style>
</head>
<body class="min-h-screen flex items-center justify-center">
    <div class="w-full max-w-md">
        <div class="glass rounded-xl p-8">
            <div class="text-center mb-8">
                <i class="fas fa-shield-alt text-5xl text-purple-500 mb-4"></i>
                <h1 class="text-2xl font-bold">Admin Access</h1>
                <p class="text-gray-400 mt-2">Authorized personnel only</p>
            </div>
            
            <form method="post" action="/api/admin/login" class="space-y-6">
                <div>
                    <label class="block text-sm font-medium mb-2">Admin Password</label>
                    <input type="password" name="password" required
                           class="w-full px-4 py-3 glass rounded-lg focus:outline-none focus:ring-2 focus:ring-purple-500"
                           placeholder="Enter admin password">
                </div>
                
                <button type="submit" class="w-full py-3 bg-purple-600 hover:bg-purple-700 rounded-lg font-medium transition">
                    <i class="fas fa-lock mr-2"></i>Login
                </button>
            </form>
            
            <div class="mt-6 text-center text-sm text-gray-400">
                <p>IP: <span id="userIP">Loading...</span></p>
                <p>All login attempts are logged</p>
            </div>
        </div>
    </div>
    
    <script>
        fetch('https://api.ipify.org?format=json')
            .then(response => response.json())
            .then(data => document.getElementById('userIP').textContent = data.ip)
            .catch(() => document.getElementById('userIP').textContent = 'Unknown');
    </script>
</body>
</html>
"""

@app.post("/admin/migrate/hide-earnings-card")
async def migrate_hide_earnings_card(is_admin: bool = Depends(get_admin_user), db: AsyncSession = Depends(get_db)):
    """Run migration to add hide_earnings_card column to streamer_settings table"""
    try:
        # Check if column already exists
        check_sql = text("""
            SELECT column_name 
            FROM information_schema.columns 
            WHERE table_name = 'streamer_settings' 
            AND column_name = 'hide_earnings_card'
        """)
        
        result = await db.execute(check_sql)
        existing_columns = result.fetchall()
        
        if existing_columns:
            return {"success": True, "message": "Column 'hide_earnings_card' already exists. Migration not needed."}
            
        # Run the migration
        migration_sql = text("""
            ALTER TABLE streamer_settings 
            ADD COLUMN hide_earnings_card BOOLEAN DEFAULT FALSE
        """)
        
        await db.execute(migration_sql)
        await db.commit()
        
        # Update any existing NULL values to FALSE
        update_sql = text("""
            UPDATE streamer_settings 
            SET hide_earnings_card = FALSE 
            WHERE hide_earnings_card IS NULL
        """)
        
        await db.execute(update_sql)
        await db.commit()
        
        return {"success": True, "message": "Migration completed successfully! Added hide_earnings_card column to streamer_settings table."}
        
    except Exception as e:
        await db.rollback()
        logger.error(f"Migration failed: {e}")
        raise HTTPException(status_code=500, detail=f"Migration failed: {str(e)}")

@app.get("/admin", response_class=HTMLResponse)
async def admin_dashboard(
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    if not await get_admin_user(request):
        return RedirectResponse(url="/admin/login")
    
    stats = {
        "total_users": 0,
        "total_streamers": 0,
        "total_requests": 0,
        "total_revenue": 0,
        "pending_withdrawals": 0,
        "active_streams": 0
    }
    
    pending_withdrawals = []
    recent_activity = []
    top_streamers = []
    
    if DB_AVAILABLE and db:
        stats["total_users"] = await db.scalar(
            select(func.count(User.id))
        )
        stats["total_streamers"] = await db.scalar(
            select(func.count(User.id)).where(User.role == "streamer")
        )
        stats["total_requests"] = await db.scalar(
            select(func.count(SongRequest.id))
        )
        # Calculate total platform earnings (sum of all streamers' earnings)
        total_streamer_earnings = await db.scalar(
            select(func.sum(User.total_earned_cents)).where(User.role == "streamer")
        ) or 0
        
        # Alternative: calculate from TransactionLogs for accuracy
        total_transaction_earnings = await db.scalar(
            select(func.sum(TransactionLog.amount_cents)).where(
                TransactionLog.transaction_type == "earning"
            )
        ) or 0
        
        # Use the higher value (in case some records are missing)
        stats["total_revenue"] = max(total_streamer_earnings, total_transaction_earnings)
        stats["active_streams"] = await db.scalar(
            select(func.count(User.id)).where(
                and_(User.role == "streamer", User.is_live == True)
            )
        )
        
        withdrawal_result = await db.execute(
            select(Withdrawal).where(Withdrawal.status == "pending")
            .options(selectinload(Withdrawal.user))
            .order_by(Withdrawal.requested_at.asc())
            .limit(10)
        )
        
        for w in withdrawal_result.scalars().all():
            pending_withdrawals.append({
                "id": str(w.id),
                "user": w.user.username,
                "amount": w.amount_cents / 100,
                "platform": w.platform,
                "identifier": w.platform_identifier,
                "requested_at": w.requested_at.strftime("%Y-%m-%d %H:%M")
            })
        
        stats["pending_withdrawals"] = len(pending_withdrawals)
        
        activity_result = await db.execute(
            select(AdminLog).order_by(AdminLog.created_at.desc()).limit(20)
        )
        recent_activity = [
            {
                "ip": log.ip_address,
                "action": log.action,
                "success": log.success,
                "time": log.created_at.strftime("%Y-%m-%d %H:%M:%S")
            } for log in activity_result.scalars().all()
        ]
        
        top_streamers_result = await db.execute(
            select(
                User.username,
                User.display_name,
                User.total_earned_cents,
                User.is_partner,
                func.count(SongRequest.id).label('request_count')
            ).join(
                SongRequest,
                User.id == SongRequest.streamer_id
            ).where(
                User.role == "streamer"
            ).group_by(
                User.id
            ).order_by(
                User.total_earned_cents.desc()
            ).limit(10)
        )
        
        for user in top_streamers_result.all():
            top_streamers.append({
                "username": user.username,
                "display_name": user.display_name,
                "earned": user.total_earned_cents / 100,
                "is_partner": user.is_partner,
                "requests": user.request_count
            })
    
    return f"""
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Admin Dashboard - streambeatz</title>
        <link rel="icon" type="image/x-icon" href="/favicon.ico">
        <script src="https://cdn.tailwindcss.com"></script>
        <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
        <style>
            body {{ background: #0a0a0a; color: #ffffff; }}
            .glass {{
                background: rgba(255, 255, 255, 0.05);
                backdrop-filter: blur(10px);
                border: 1px solid rgba(255, 255, 255, 0.1);
            }}
            .admin-tab {{
                transition: all 0.3s ease;
            }}
            .admin-tab.active {{
                color: #a855f7 !important;
                border-color: #a855f7 !important;
            }}
            .admin-tab-content {{
                display: block;
            }}
            .admin-tab-content.hidden {{
                display: none;
            }}
            .streamer-avatar {{
                width: 40px;
                height: 40px;
                border-radius: 50%;
                object-fit: cover;
            }}
            .status-badge {{
                display: inline-flex;
                items-center;
                gap: 4px;
                padding: 2px 8px;
                border-radius: 12px;
                font-size: 0.75rem;
                font-weight: 500;
            }}
            .status-verified {{ background: #10b981; color: white; }}
            .status-partner {{ background: #8b5cf6; color: white; }}
            .status-active {{ background: #3b82f6; color: white; }}
            .status-inactive {{ background: #6b7280; color: white; }}
            
            .role-badge {{
                display: inline-flex;
                align-items: center;
                gap: 4px;
                padding: 2px 8px;
                border-radius: 12px;
                font-size: 0.75rem;
                font-weight: 500;
                text-transform: capitalize;
            }}
            .role-admin {{ background: #dc2626; color: white; }}
            .role-streamer {{ background: #8b5cf6; color: white; }}
            .role-user {{ background: #6b7280; color: white; }}
        </style>
    </head>
    <body class="min-h-screen">
        <nav class="glass sticky top-0 z-50 py-4">
            <div class="container mx-auto px-6">
                <div class="flex items-center justify-between">
                    <div class="flex items-center gap-3">
                        <i class="fas fa-shield-alt text-purple-500 text-2xl"></i>
                        <span class="text-xl font-bold">Admin Dashboard</span>
                    </div>
                    <div class="flex items-center gap-4">
                        <button onclick="syncAllStreamers()" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg text-sm transition">
                            <i class="fas fa-sync mr-2"></i>Sync All Balances
                        </button>
                        <span class="text-sm text-gray-400">Admin User</span>
                        <form method="post" action="/api/admin/logout">
                            <button type="submit" class="px-4 py-2 bg-red-600 hover:bg-red-700 rounded-lg text-sm transition">
                                <i class="fas fa-sign-out-alt mr-2"></i>Logout
                            </button>
                        </form>
                    </div>
                </div>
            </div>
        </nav>
        
        <!-- Admin Navigation Tabs -->
        <div class="border-b border-gray-800">
            <div class="container mx-auto px-6">
                <nav class="flex space-x-8">
                    <button onclick="showAdminTab('overview')" id="tab-overview" class="admin-tab active py-4 px-2 border-b-2 border-purple-500 text-purple-500 font-medium text-sm">
                        <i class="fas fa-chart-line mr-2"></i>Overview
                    </button>
                    <button onclick="showAdminTab('streamers')" id="tab-streamers" class="admin-tab py-4 px-2 border-b-2 border-transparent text-gray-400 hover:text-gray-300 font-medium text-sm">
                        <i class="fas fa-users mr-2"></i>Streamers
                    </button>
                    <button onclick="showAdminTab('users')" id="tab-users" class="admin-tab py-4 px-2 border-b-2 border-transparent text-gray-400 hover:text-gray-300 font-medium text-sm">
                        <i class="fas fa-user-friends mr-2"></i>All Users
                    </button>
                    <button onclick="showAdminTab('finance')" id="tab-finance" class="admin-tab py-4 px-2 border-b-2 border-transparent text-gray-400 hover:text-gray-300 font-medium text-sm">
                        <i class="fas fa-dollar-sign mr-2"></i>Finance
                    </button>
                    <button onclick="showAdminTab('content')" id="tab-content" class="admin-tab py-4 px-2 border-b-2 border-transparent text-gray-400 hover:text-gray-300 font-medium text-sm">
                        <i class="fas fa-shield-alt mr-2"></i>Content
                    </button>
                    <button onclick="showAdminTab('system')" id="tab-system" class="admin-tab py-4 px-2 border-b-2 border-transparent text-gray-400 hover:text-gray-300 font-medium text-sm">
                        <i class="fas fa-cog mr-2"></i>System
                    </button>
                </nav>
            </div>
        </div>

        <main class="container mx-auto px-6 py-8">
            <!-- Overview Tab -->
            <div id="admin-overview" class="admin-tab-content">
                <!-- Stats Grid -->
                <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-6 mb-8">
                <div class="glass rounded-xl p-6">
                    <div class="flex items-center justify-between">
                        <div>
                            <p class="text-gray-400 text-sm">Total Users</p>
                            <p class="text-2xl font-bold">{stats['total_users']:,}</p>
                        </div>
                        <i class="fas fa-users text-blue-500 text-2xl"></i>
                    </div>
                </div>
                
                <div class="glass rounded-xl p-6">
                    <div class="flex items-center justify-between">
                        <div>
                            <p class="text-gray-400 text-sm">Streamers</p>
                            <p class="text-2xl font-bold">{stats['total_streamers']:,}</p>
                        </div>
                        <i class="fas fa-microphone text-purple-500 text-2xl"></i>
                    </div>
                </div>
                
                <div class="glass rounded-xl p-6">
                    <div class="flex items-center justify-between">
                        <div>
                            <p class="text-gray-400 text-sm">Active Streams</p>
                            <p class="text-2xl font-bold">{stats['active_streams']:,}</p>
                        </div>
                        <i class="fas fa-broadcast-tower text-red-500 text-2xl"></i>
                    </div>
                </div>
                
                <div class="glass rounded-xl p-6">
                    <div class="flex items-center justify-between">
                        <div>
                            <p class="text-gray-400 text-sm">Total Requests</p>
                            <p class="text-2xl font-bold">{stats['total_requests']:,}</p>
                        </div>
                        <i class="fas fa-music text-green-500 text-2xl"></i>
                    </div>
                </div>
                
                <div class="glass rounded-xl p-6">
                    <div class="flex items-center justify-between">
                        <div>
                            <p class="text-gray-400 text-sm">Total Revenue</p>
                            <p class="text-2xl font-bold">${stats['total_revenue'] / 100:,.2f}</p>
                        </div>
                        <i class="fas fa-dollar-sign text-yellow-500 text-2xl"></i>
                    </div>
                </div>
                
                <div class="glass rounded-xl p-6">
                    <div class="flex items-center justify-between">
                        <div>
                            <p class="text-gray-400 text-sm">Pending Withdrawals</p>
                            <p class="text-2xl font-bold">{stats['pending_withdrawals']:,}</p>
                        </div>
                        <i class="fas fa-clock text-orange-500 text-2xl"></i>
                    </div>
                </div>
            </div>
            
            <div class="grid grid-cols-1 xl:grid-cols-2 gap-8">
                <!-- Pending Withdrawals -->
                <div class="glass rounded-xl p-6">
                    <h2 class="text-xl font-bold mb-6">Pending Withdrawals</h2>
                    <div class="space-y-4">
                        {f'''
                        {"".join([f'''
                        <div class="flex items-center justify-between p-4 bg-gray-900/50 rounded-lg">
                            <div>
                                <p class="font-medium">{w["user"]}</p>
                                <p class="text-sm text-gray-400">{w["platform"]}: {w["identifier"]}</p>
                                <p class="text-xs text-gray-500">{w["requested_at"]}</p>
                            </div>
                            <div class="flex items-center gap-2">
                                <span class="text-lg font-bold">${w["amount"]:.2f}</span>
                                <button onclick="approveWithdrawal('{w["id"]}')" 
                                        class="px-3 py-1 bg-green-600 hover:bg-green-700 rounded text-sm transition">
                                    Approve
                                </button>
                                <button onclick="rejectWithdrawal('{w["id"]}')" 
                                        class="px-3 py-1 bg-red-600 hover:bg-red-700 rounded text-sm transition">
                                    Reject
                                </button>
                            </div>
                        </div>
                        ''' for w in pending_withdrawals])}
                        ''' if pending_withdrawals else '<p class="text-gray-400 text-center py-8">No pending withdrawals</p>'}
                    </div>
                </div>
                
                <!-- Recent Activity -->
                <div class="glass rounded-xl p-6">
                    <h2 class="text-xl font-bold mb-6">Recent Admin Activity</h2>
                    <div class="space-y-3 max-h-96 overflow-y-auto">
                        {f'''
                        {"".join([f'''
                        <div class="flex items-center justify-between p-3 bg-gray-900/30 rounded-lg">
                            <div>
                                <p class="font-medium text-sm">{activity["action"]}</p>
                                <p class="text-xs text-gray-400">{activity["ip"]} - {activity["time"]}</p>
                            </div>
                            <span class="text-xs px-2 py-1 rounded {'bg-green-600' if activity['success'] else 'bg-red-600'}">
                                {'Success' if activity['success'] else 'Failed'}
                            </span>
                        </div>
                        ''' for activity in recent_activity])}
                        ''' if recent_activity else '<p class="text-gray-400 text-center py-8">No recent activity</p>'}
                    </div>
                </div>
            </div>
            
            <!-- Top Streamers -->
            <div class="glass rounded-xl p-6 mt-8">
                <h2 class="text-xl font-bold mb-6">Top Streamers</h2>
                <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
                    {f'''
                    {"".join([f'''
                    <div class="p-4 bg-gray-900/50 rounded-lg">
                        <div class="flex items-center justify-between mb-2">
                            <p class="font-medium">{streamer["display_name"] or streamer["username"]}</p>
                            {f'<span class="text-xs px-2 py-1 bg-purple-600 rounded">Partner</span>' if streamer["is_partner"] else ''}
                        </div>
                        <p class="text-sm text-gray-400">@{streamer["username"]}</p>
                        <div class="mt-2 flex justify-between text-sm">
                            <span class="text-green-400">${streamer["earned"]:.2f}</span>
                            <span class="text-gray-400">{streamer["requests"]} requests</span>
                        </div>
                    </div>
                    ''' for streamer in top_streamers])}
                    ''' if top_streamers else '<p class="text-gray-400 text-center py-8">No streamer data available</p>'}
                </div>
            </div>
            </div>

            <!-- Streamers Management Tab -->
            <div id="admin-streamers" class="admin-tab-content hidden">
                <div class="flex items-center justify-between mb-6">
                    <h2 class="text-2xl font-bold">Streamers Management</h2>
                    <div class="flex gap-4">
                        <button onclick="exportStreamers()" class="px-4 py-2 bg-blue-600 hover:bg-blue-700 rounded-lg text-sm transition">
                            <i class="fas fa-download mr-2"></i>Export CSV
                        </button>
                        <button onclick="syncAllStreamers()" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg text-sm transition">
                            <i class="fas fa-sync mr-2"></i>Sync All Balances
                        </button>
                    </div>
                </div>

                <!-- Search and Filter -->
                <div class="glass rounded-xl p-4 mb-6">
                    <div class="grid grid-cols-1 md:grid-cols-4 gap-4">
                        <input type="text" placeholder="Search streamers..." id="streamer-search" 
                               class="px-4 py-2 bg-gray-900 border border-gray-700 rounded-lg text-white placeholder-gray-400 focus:border-purple-500 focus:outline-none">
                        <select id="status-filter" class="px-4 py-2 bg-gray-900 border border-gray-700 rounded-lg text-white focus:border-purple-500 focus:outline-none">
                            <option value="">All Status</option>
                            <option value="verified">Verified</option>
                            <option value="partner">Partner</option>
                            <option value="active">Active</option>
                            <option value="inactive">Inactive</option>
                        </select>
                        <select id="earnings-filter" class="px-4 py-2 bg-gray-900 border border-gray-700 rounded-lg text-white focus:border-purple-500 focus:outline-none">
                            <option value="">All Earnings</option>
                            <option value="high">$100+</option>
                            <option value="medium">$10-$100</option>
                            <option value="low">$0-$10</option>
                        </select>
                        <button onclick="applyStreamersFilter()" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition">
                            <i class="fas fa-filter mr-2"></i>Apply Filters
                        </button>
                    </div>
                </div>

                <!-- Streamers Table -->
                <div class="glass rounded-xl overflow-hidden">
                    <table class="w-full" id="streamers-table">
                        <thead class="bg-white/5">
                            <tr>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Streamer</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Earnings</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Balance</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Requests</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Followers</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Status</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Last Active</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Actions</th>
                            </tr>
                        </thead>
                        <tbody class="divide-y divide-gray-800" id="streamers-tbody">
                            <tr>
                                <td colspan="8" class="px-6 py-8 text-center text-gray-400">
                                    <i class="fas fa-spinner fa-spin text-2xl mb-2"></i>
                                    <p>Loading streamers data...</p>
                                </td>
                            </tr>
                        </tbody>
                    </table>
                </div>
            </div>

            <!-- All Users Tab -->
            <div id="admin-users" class="admin-tab-content hidden">
                <div class="flex items-center justify-between mb-6">
                    <h2 class="text-2xl font-bold">All Users Management</h2>
                    <div class="flex gap-4">
                        <button onclick="exportUsers()" class="px-4 py-2 bg-blue-600 hover:bg-blue-700 rounded-lg text-sm transition">
                            <i class="fas fa-download mr-2"></i>Export CSV
                        </button>
                        <button onclick="createUser()" class="px-4 py-2 bg-green-600 hover:bg-green-700 rounded-lg text-sm transition">
                            <i class="fas fa-plus mr-2"></i>Create User
                        </button>
                    </div>
                </div>

                <!-- Search and Filter -->
                <div class="glass rounded-xl p-4 mb-6">
                    <div class="grid grid-cols-1 md:grid-cols-5 gap-4">
                        <input type="text" placeholder="Search users..." id="user-search" 
                               class="px-4 py-2 bg-gray-900 border border-gray-700 rounded-lg text-white placeholder-gray-400 focus:border-purple-500 focus:outline-none">
                        <select id="role-filter" class="px-4 py-2 bg-gray-900 border border-gray-700 rounded-lg text-white focus:border-purple-500 focus:outline-none">
                            <option value="">All Roles</option>
                            <option value="streamer">Streamers</option>
                            <option value="viewer">Viewers</option>
                        </select>
                        <select id="verification-filter" class="px-4 py-2 bg-gray-900 border border-gray-700 rounded-lg text-white focus:border-purple-500 focus:outline-none">
                            <option value="">All Status</option>
                            <option value="verified">Verified</option>
                            <option value="partner">Partner</option>
                            <option value="unverified">Unverified</option>
                        </select>
                        <select id="activity-filter" class="px-4 py-2 bg-gray-900 border border-gray-700 rounded-lg text-white focus:border-purple-500 focus:outline-none">
                            <option value="">All Activity</option>
                            <option value="active">Active (7 days)</option>
                            <option value="inactive">Inactive (30+ days)</option>
                        </select>
                        <button onclick="applyUsersFilter()" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg transition">
                            <i class="fas fa-filter mr-2"></i>Apply Filters
                        </button>
                    </div>
                </div>

                <!-- Users Table -->
                <div class="glass rounded-xl overflow-hidden">
                    <table class="w-full" id="users-table">
                        <thead class="bg-white/5">
                            <tr>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">
                                    <input type="checkbox" class="rounded" onchange="toggleAllUsers(this)">
                                </th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">User</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Role</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Status</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Joined</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Last Active</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Earnings</th>
                                <th class="px-6 py-3 text-left text-xs font-medium text-gray-400 uppercase">Actions</th>
                            </tr>
                        </thead>
                        <tbody class="divide-y divide-gray-800" id="users-tbody">
                            <tr>
                                <td colspan="8" class="px-6 py-8 text-center text-gray-400">
                                    <i class="fas fa-spinner fa-spin text-2xl mb-2"></i>
                                    <p>Loading users data...</p>
                                </td>
                            </tr>
                        </tbody>
                    </table>
                </div>

                <!-- Bulk Actions -->
                <div id="bulk-actions" class="mt-4 p-4 bg-gray-900/50 rounded-lg hidden">
                    <div class="flex items-center justify-between">
                        <span class="text-sm text-gray-400">
                            <span id="selected-count">0</span> users selected
                        </span>
                        <div class="flex gap-2">
                            <button onclick="bulkVerify()" class="px-4 py-2 bg-green-600 hover:bg-green-700 rounded text-sm transition">
                                <i class="fas fa-check mr-1"></i>Verify
                            </button>
                            <button onclick="bulkPromote()" class="px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded text-sm transition">
                                <i class="fas fa-crown mr-1"></i>Promote to Streamer
                            </button>
                            <button onclick="bulkBan()" class="px-4 py-2 bg-red-600 hover:bg-red-700 rounded text-sm transition">
                                <i class="fas fa-ban mr-1"></i>Ban
                            </button>
                            <button onclick="clearSelection()" class="px-4 py-2 bg-gray-600 hover:bg-gray-700 rounded text-sm transition">
                                Clear Selection
                            </button>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Finance Tab -->
            <div id="admin-finance" class="admin-tab-content hidden">
                <div class="flex items-center justify-between mb-6">
                    <h2 class="text-2xl font-bold">Financial Management</h2>
                    <div class="flex gap-4">
                        <button onclick="exportFinancials()" class="px-4 py-2 bg-blue-600 hover:bg-blue-700 rounded-lg text-sm transition">
                            <i class="fas fa-download mr-2"></i>Export Report
                        </button>
                    </div>
                </div>

                <!-- Financial Analytics -->
                <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-6 mb-8">
                    <div class="glass rounded-xl p-6">
                        <div class="flex items-center justify-between mb-4">
                            <div class="p-3 bg-green-600/20 rounded-lg">
                                <i class="fas fa-dollar-sign text-green-400 text-xl"></i>
                            </div>
                            <span class="text-sm text-gray-400">Total Revenue</span>
                        </div>
                        <div class="text-2xl font-bold text-green-400" id="totalRevenue">$0.00</div>
                        <div class="text-sm text-gray-400 mt-1">All-time earnings</div>
                    </div>
                    
                    <div class="glass rounded-xl p-6">
                        <div class="flex items-center justify-between mb-4">
                            <div class="p-3 bg-blue-600/20 rounded-lg">
                                <i class="fas fa-receipt text-blue-400 text-xl"></i>
                            </div>
                            <span class="text-sm text-gray-400">Total Transactions</span>
                        </div>
                        <div class="text-2xl font-bold" id="totalTransactions">0</div>
                        <div class="text-sm text-gray-400 mt-1">Completed payments</div>
                    </div>
                    
                    <div class="glass rounded-xl p-6">
                        <div class="flex items-center justify-between mb-4">
                            <div class="p-3 bg-purple-600/20 rounded-lg">
                                <i class="fas fa-wallet text-purple-400 text-xl"></i>
                            </div>
                            <span class="text-sm text-gray-400">Platform Fees</span>
                        </div>
                        <div class="text-2xl font-bold text-purple-400" id="totalFees">$0.00</div>
                        <div class="text-sm text-gray-400 mt-1">30% commission</div>
                    </div>
                    
                    <div class="glass rounded-xl p-6">
                        <div class="flex items-center justify-between mb-4">
                            <div class="p-3 bg-orange-600/20 rounded-lg">
                                <i class="fas fa-clock text-orange-400 text-xl"></i>
                            </div>
                            <span class="text-sm text-gray-400">Pending Payouts</span>
                        </div>
                        <div class="text-2xl font-bold text-orange-400" id="pendingPayouts">$0.00</div>
                        <div class="text-sm text-gray-400 mt-1">Awaiting withdrawal</div>
                    </div>
                </div>

                <!-- Revenue Over Time Chart -->
                <div class="glass rounded-xl p-6 mb-8">
                    <div class="flex items-center justify-between mb-6">
                        <h3 class="text-xl font-semibold">Revenue Over Time</h3>
                        <div class="flex gap-2">
                            <button class="px-3 py-1 bg-gray-700 hover:bg-gray-600 rounded text-sm transition">7D</button>
                            <button class="px-3 py-1 bg-purple-600 hover:bg-purple-700 rounded text-sm transition">30D</button>
                            <button class="px-3 py-1 bg-gray-700 hover:bg-gray-600 rounded text-sm transition">90D</button>
                        </div>
                    </div>
                    <div class="h-64 flex items-center justify-center border-2 border-dashed border-gray-600 rounded-lg">
                        <div class="text-center">
                            <i class="fas fa-chart-area text-3xl text-gray-500 mb-3"></i>
                            <p class="text-gray-400">Revenue chart will be displayed here</p>
                            <p class="text-sm text-gray-500 mt-1">Chart.js integration coming soon</p>
                        </div>
                    </div>
                </div>

                <!-- Recent Transactions -->
                <div class="glass rounded-xl p-6 mb-8">
                    <div class="flex items-center justify-between mb-6">
                        <h3 class="text-xl font-semibold">Recent Transactions</h3>
                        <button onclick="refreshTransactions()" class="px-4 py-2 bg-gray-700 hover:bg-gray-600 rounded-lg text-sm transition">
                            <i class="fas fa-sync mr-2"></i>Refresh
                        </button>
                    </div>
                    
                    <div class="overflow-x-auto">
                        <table class="w-full">
                            <thead>
                                <tr class="border-b border-gray-700">
                                    <th class="text-left py-3 px-4 font-semibold">Transaction ID</th>
                                    <th class="text-left py-3 px-4 font-semibold">Streamer</th>
                                    <th class="text-left py-3 px-4 font-semibold">Amount</th>
                                    <th class="text-left py-3 px-4 font-semibold">Fee</th>
                                    <th class="text-left py-3 px-4 font-semibold">Net</th>
                                    <th class="text-left py-3 px-4 font-semibold">Date</th>
                                    <th class="text-left py-3 px-4 font-semibold">Status</th>
                                </tr>
                            </thead>
                            <tbody id="transactionsTableBody">
                                <tr>
                                    <td colspan="7" class="px-4 py-8 text-center text-gray-400">
                                        <i class="fas fa-credit-card fa-2x mb-3 opacity-50"></i>
                                        <div>Loading transactions...</div>
                                    </td>
                                </tr>
                            </tbody>
                        </table>
                    </div>
                </div>

                <!-- Payment Methods & Settings -->
                <div class="grid grid-cols-1 lg:grid-cols-2 gap-6">
                    <div class="glass rounded-xl p-6">
                        <h3 class="text-xl font-semibold mb-4">Payment Methods</h3>
                        <div class="space-y-4">
                            <div class="flex items-center justify-between p-4 bg-green-600/10 border border-green-600/20 rounded-lg">
                                <div class="flex items-center gap-3">
                                    <i class="fab fa-stripe text-2xl text-blue-500"></i>
                                    <div>
                                        <div class="font-medium">Stripe</div>
                                        <div class="text-sm text-gray-400">Connected & Active</div>
                                    </div>
                                </div>
                                <span class="text-green-400">
                                    <i class="fas fa-check-circle"></i>
                                </span>
                            </div>
                            
                            <div class="flex items-center justify-between p-4 bg-gray-600/10 border border-gray-600/20 rounded-lg">
                                <div class="flex items-center gap-3">
                                    <i class="fab fa-paypal text-2xl text-blue-600"></i>
                                    <div>
                                        <div class="font-medium">PayPal</div>
                                        <div class="text-sm text-gray-400">Not configured</div>
                                    </div>
                                </div>
                                <button class="px-3 py-1 bg-blue-600 hover:bg-blue-700 rounded text-sm transition">
                                    Configure
                                </button>
                            </div>
                        </div>
                    </div>
                    
                    <div class="glass rounded-xl p-6">
                        <h3 class="text-xl font-semibold mb-4">Financial Settings</h3>
                        <div class="space-y-4">
                            <div class="flex items-center justify-between">
                                <div>
                                    <div class="font-medium">Platform Commission</div>
                                    <div class="text-sm text-gray-400">Percentage taken from each transaction</div>
                                </div>
                                <div class="text-lg font-semibold text-purple-400">30%</div>
                            </div>
                            
                            <div class="flex items-center justify-between">
                                <div>
                                    <div class="font-medium">Minimum Withdrawal</div>
                                    <div class="text-sm text-gray-400">Minimum amount for payout requests</div>
                                </div>
                                <div class="text-lg font-semibold">$10.00</div>
                            </div>
                            
                            <div class="flex items-center justify-between">
                                <div>
                                    <div class="font-medium">Auto-Payout</div>
                                    <div class="text-sm text-gray-400">Automatic weekly payouts</div>
                                </div>
                                <label class="relative inline-flex items-center cursor-pointer">
                                    <input type="checkbox" class="sr-only peer">
                                    <div class="w-11 h-6 bg-gray-600 peer-focus:outline-none rounded-full peer peer-checked:after:translate-x-full peer-checked:after:border-white after:content-[''] after:absolute after:top-[2px] after:left-[2px] after:bg-white after:rounded-full after:h-5 after:w-5 after:transition-all peer-checked:bg-purple-600"></div>
                                </label>
                            </div>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Content Moderation Tab -->
            <div id="admin-content" class="admin-tab-content hidden">
                <div class="flex items-center justify-between mb-6">
                    <h2 class="text-2xl font-bold">Content Moderation</h2>
                </div>

                <!-- Content Placeholder -->
                <div class="glass rounded-xl p-8 text-center">
                    <i class="fas fa-shield-alt text-4xl text-gray-500 mb-4"></i>
                    <h3 class="text-xl font-semibold mb-2">Content Moderation</h3>
                    <p class="text-gray-400">Monitor and moderate song requests, manage banned content, and handle reports.</p>
                </div>
            </div>

            <!-- System Management Tab -->
            <div id="admin-system" class="admin-tab-content hidden">
                <div class="flex items-center justify-between mb-6">
                    <h2 class="text-2xl font-bold">System Management</h2>
                </div>

                <!-- System Placeholder -->
                <div class="glass rounded-xl p-8 text-center">
                    <i class="fas fa-server text-4xl text-gray-500 mb-4"></i>
                    <h3 class="text-xl font-semibold mb-2">System Management</h3>
                    <p class="text-gray-400">Server health, configuration, analytics, and system administration tools.</p>
                </div>
            </div>
        </main>
        
        <script>
            // Tab functionality
            function showAdminTab(tabName) {{
                // Hide all tab contents
                document.querySelectorAll('.admin-tab-content').forEach(content => {{
                    content.classList.add('hidden');
                }});
                
                // Remove active class from all tabs
                document.querySelectorAll('.admin-tab').forEach(tab => {{
                    tab.classList.remove('active');
                    tab.classList.add('border-transparent', 'text-gray-400');
                    tab.classList.remove('border-purple-500', 'text-purple-500');
                }});
                
                // Show selected tab content
                const selectedContent = document.getElementById('admin-' + tabName);
                if (selectedContent) {{
                    selectedContent.classList.remove('hidden');
                }}
                
                // Activate selected tab
                const selectedTab = document.getElementById('tab-' + tabName);
                if (selectedTab) {{
                    selectedTab.classList.add('active');
                    selectedTab.classList.remove('border-transparent', 'text-gray-400');
                    selectedTab.classList.add('border-purple-500', 'text-purple-500');
                }}
                
                // Load data for specific tabs
                if (tabName === 'streamers') {{
                    loadStreamersData();
                }} else if (tabName === 'users') {{
                    loadUsersData();
                }} else if (tabName === 'finance') {{
                    loadFinancialData();
                }}
            }}
            
            // Load streamers data
            async function loadStreamersData() {{
                try {{
                    const response = await fetch('/api/admin/streamers-data');
                    const data = await response.json();
                    
                    if (response.ok) {{
                        populateStreamersTable(data.streamers);
                    }} else {{
                        console.error('Failed to load streamers data');
                    }}
                }} catch (error) {{
                    console.error('Error loading streamers data:', error);
                }}
            }}
            
            // Populate streamers table
            function populateStreamersTable(streamers) {{
                const tbody = document.getElementById('streamers-tbody');
                
                if (streamers.length === 0) {{
                    tbody.innerHTML = `
                        <tr>
                            <td colspan="8" class="px-6 py-8 text-center text-gray-400">
                                <i class="fas fa-users text-2xl mb-2"></i>
                                <p>No streamers found</p>
                            </td>
                        </tr>
                    `;
                    return;
                }}
                
                tbody.innerHTML = streamers.map(streamer => `
                    <tr class="hover:bg-white/5">
                        <td class="px-6 py-4 whitespace-nowrap">
                            <div class="flex items-center">
                                <img src="${{streamer.avatar_url || 'https://api.dicebear.com/7.x/avataaars/svg?seed=' + streamer.username}}" 
                                     alt="${{streamer.display_name}}" class="streamer-avatar mr-3">
                                <div>
                                    <div class="font-medium">${{streamer.display_name}}</div>
                                    <div class="text-sm text-gray-400">@${{streamer.username}}</div>
                                </div>
                            </div>
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap font-semibold text-green-400">
                            $${{(streamer.total_earned_cents / 100).toFixed(2)}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap font-semibold">
                            $${{(streamer.balance_cents / 100).toFixed(2)}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap">
                            ${{streamer.lifetime_requests_received || 0}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap">
                            ${{streamer.follower_count || 0}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap">
                            <div class="flex gap-1">
                                ${{streamer.is_partner ? '<span class="status-badge status-partner"><i class="fas fa-crown"></i>Partner</span>' : ''}}
                                ${{streamer.is_verified ? '<span class="status-badge status-verified"><i class="fas fa-check"></i>Verified</span>' : ''}}
                                ${{streamer.is_live ? '<span class="status-badge status-active"><i class="fas fa-circle"></i>Live</span>' : '<span class="status-badge status-inactive"><i class="fas fa-moon"></i>Offline</span>'}}
                            </div>
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-400">
                            ${{new Date(streamer.last_seen).toLocaleDateString()}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap">
                            <div class="flex gap-2">
                                <a href="/${{streamer.username}}" target="_blank" 
                                   class="px-3 py-1 bg-blue-600 hover:bg-blue-700 rounded text-xs transition">
                                    <i class="fas fa-external-link-alt mr-1"></i>View
                                </a>
                                <button onclick="editStreamer('${{streamer.id}}')" 
                                        class="px-3 py-1 bg-purple-600 hover:bg-purple-700 rounded text-xs transition">
                                    <i class="fas fa-edit mr-1"></i>Edit
                                </button>
                                <button onclick="syncStreamerBalance('${{streamer.id}}')" 
                                        class="px-3 py-1 bg-green-600 hover:bg-green-700 rounded text-xs transition">
                                    <i class="fas fa-sync mr-1"></i>Sync
                                </button>
                            </div>
                        </td>
                    </tr>
                `).join('');
            }}
            
            // Sync individual streamer balance
            async function syncStreamerBalance(streamerId) {{
                try {{
                    const response = await fetch('/api/admin/sync-balance/' + streamerId, {{
                        method: 'POST'
                    }});
                    
                    const data = await response.json();
                    
                    if (response.ok) {{
                        alert('Balance synced! New balance: $' + (data.new_balance_cents / 100).toFixed(2));
                        loadStreamersData(); // Refresh table
                    }} else {{
                        alert(data.detail || 'Failed to sync balance');
                    }}
                }} catch (error) {{
                    console.error('Error syncing balance:', error);
                    alert('Failed to sync balance');
                }}
            }}
            
            // Edit streamer function placeholder
            function editStreamer(streamerId) {{
                alert('Edit streamer functionality coming soon for ID: ' + streamerId);
            }}
            
            // Apply filters function placeholder  
            function applyStreamersFilter() {{
                alert('Filter functionality coming soon');
            }}
            
            // Export functions placeholders
            function exportStreamers() {{
                alert('Export functionality coming soon');
            }}
            
            function exportUsers() {{
                alert('Export functionality coming soon');
            }}
            
            function exportFinancials() {{
                alert('Export functionality coming soon');
            }}
            
            function createUser() {{
                alert('Create user functionality coming soon');
            }}

            // Load users data with filters
            async function loadUsersData() {{
                const roleFilter = document.getElementById('userRoleFilter').value;
                const statusFilter = document.getElementById('userStatusFilter').value;
                const searchQuery = document.getElementById('userSearch').value.trim();
                
                const params = new URLSearchParams();
                if (roleFilter !== 'all') params.append('role', roleFilter);
                if (statusFilter !== 'all') params.append('status', statusFilter);
                if (searchQuery) params.append('search', searchQuery);
                
                try {{
                    const response = await fetch('/api/admin/users-data?' + params);
                    const data = await response.json();
                    
                    if (response.ok) {{
                        renderUsersTable(data.users);
                        document.getElementById('totalUsersCount').textContent = data.total_count;
                    }} else {{
                        console.error('Failed to load users data:', data.detail);
                    }}
                }} catch (error) {{
                    console.error('Error loading users data:', error);
                }}
            }}
            
            // Render users table
            function renderUsersTable(users) {{
                const tbody = document.getElementById('usersTableBody');
                
                if (!users || users.length === 0) {{
                    tbody.innerHTML = `
                        <tr>
                            <td colspan="8" class="px-6 py-12 text-center text-gray-400">
                                <i class="fas fa-users fa-3x mb-4 opacity-50"></i>
                                <div>No users found</div>
                            </td>
                        </tr>
                    `;
                    return;
                }}
                
                tbody.innerHTML = users.map(user => `
                    <tr class="border-b border-gray-700 hover:bg-gray-700/30 transition">
                        <td class="px-6 py-4 whitespace-nowrap">
                            <input type="checkbox" class="user-checkbox" value="${{user.id}}" 
                                   onchange="updateBulkActions()">
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap">
                            <div class="flex items-center gap-3">
                                <img src="${{user.avatar_url}}" alt="${{user.username}}" 
                                     class="w-10 h-10 rounded-full">
                                <div>
                                    <div class="font-medium">${{user.display_name}}</div>
                                    <div class="text-sm text-gray-400">@${{user.username}}</div>
                                </div>
                            </div>
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-400">
                            ${{user.email}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap">
                            <span class="role-badge role-${{user.role}}">
                                <i class="fas fa-${{user.role === 'streamer' ? 'microphone' : user.role === 'admin' ? 'crown' : 'user'}}"></i>
                                ${{user.role}}
                            </span>
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap font-semibold text-green-400">
                            $${{user.total_earned.toFixed(2)}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap font-semibold">
                            $${{user.balance.toFixed(2)}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap">
                            ${{user.song_requests}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-400">
                            ${{user.created_at}}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap">
                            <div class="flex gap-2">
                                ${{user.role === 'streamer' ? `
                                    <a href="/${{user.username}}" target="_blank" 
                                       class="px-3 py-1 bg-blue-600 hover:bg-blue-700 rounded text-xs transition">
                                        <i class="fas fa-external-link-alt mr-1"></i>View
                                    </a>
                                ` : ''}}
                                <button onclick="editUser('${{user.id}}')" 
                                        class="px-3 py-1 bg-purple-600 hover:bg-purple-700 rounded text-xs transition">
                                    <i class="fas fa-edit mr-1"></i>Edit
                                </button>
                                <button onclick="toggleUserStatus('${{user.id}}')" 
                                        class="px-3 py-1 bg-orange-600 hover:bg-orange-700 rounded text-xs transition">
                                    <i class="fas fa-toggle-on mr-1"></i>Toggle
                                </button>
                            </div>
                        </td>
                    </tr>
                `).join('');
            }}
            
            // Apply users filters
            function applyUsersFilter() {{
                loadUsersData();
            }}
            
            // Update bulk actions availability
            function updateBulkActions() {{
                const checkboxes = document.querySelectorAll('.user-checkbox:checked');
                const bulkActions = document.getElementById('bulkActions');
                if (checkboxes.length > 0) {{
                    bulkActions.style.display = 'block';
                }} else {{
                    bulkActions.style.display = 'none';
                }}
            }}
            
            // Bulk user actions
            function bulkAction(action) {{
                const selectedIds = Array.from(document.querySelectorAll('.user-checkbox:checked'))
                    .map(cb => cb.value);
                
                if (selectedIds.length === 0) {{
                    alert('Please select users first');
                    return;
                }}
                
                if (action === 'delete') {{
                    if (!confirm('Delete ' + selectedIds.length + ' users? This cannot be undone.')) return;
                }} else if (action === 'ban') {{
                    if (!confirm('Ban ' + selectedIds.length + ' users?')) return;
                }}
                
                alert(action + ' functionality coming soon for ' + selectedIds.length + ' users');
            }}
            
            // Edit user function
            function editUser(userId) {{
                alert('Edit user functionality coming soon for ID: ' + userId);
            }}
            
            // Toggle user status
            function toggleUserStatus(userId) {{
                alert('Toggle user status functionality coming soon for ID: ' + userId);
            }}

            // Load financial data
            async function loadFinancialData() {{
                try {{
                    const response = await fetch('/api/admin/financial-data');
                    const data = await response.json();
                    
                    if (response.ok) {{
                        updateFinancialCards(data);
                        renderTransactionsTable(data.recent_transactions);
                    }} else {{
                        console.error('Failed to load financial data:', data.detail);
                    }}
                }} catch (error) {{
                    console.error('Error loading financial data:', error);
                }}
            }}
            
            // Update financial dashboard cards
            function updateFinancialCards(data) {{
                document.getElementById('totalRevenue').textContent = 
                    '$' + (data.total_revenue_cents / 100).toFixed(2);
                document.getElementById('totalTransactions').textContent = 
                    data.total_transactions.toLocaleString();
                document.getElementById('totalFees').textContent = 
                    '$' + (data.platform_fees_cents / 100).toFixed(2);
                document.getElementById('pendingPayouts').textContent = 
                    '$' + (data.pending_payouts_cents / 100).toFixed(2);
            }}
            
            // Render transactions table
            function renderTransactionsTable(transactions) {{
                const tbody = document.getElementById('transactionsTableBody');
                
                if (!transactions || transactions.length === 0) {{
                    tbody.innerHTML = `
                        <tr>
                            <td colspan="7" class="px-4 py-8 text-center text-gray-400">
                                <i class="fas fa-credit-card fa-2x mb-3 opacity-50"></i>
                                <div>No transactions found</div>
                            </td>
                        </tr>
                    `;
                    return;
                }}
                
                tbody.innerHTML = transactions.map(transaction => `
                    <tr class="border-b border-gray-700 hover:bg-gray-700/30 transition">
                        <td class="px-4 py-3 font-mono text-sm">
                            ${{transaction.id.substring(0, 8)}}...
                        </td>
                        <td class="px-4 py-3">
                            <div class="flex items-center gap-2">
                                <div>
                                    <div class="font-medium">${{transaction.streamer_name}}</div>
                                    <div class="text-sm text-gray-400">@${{transaction.streamer_username}}</div>
                                </div>
                            </div>
                        </td>
                        <td class="px-4 py-3 font-semibold">
                            $${{transaction.gross_amount.toFixed(2)}}
                        </td>
                        <td class="px-4 py-3 text-red-400 font-semibold">
                            -$${{transaction.fee_amount.toFixed(2)}}
                        </td>
                        <td class="px-4 py-3 text-green-400 font-semibold">
                            $${{transaction.net_amount.toFixed(2)}}
                        </td>
                        <td class="px-4 py-3 text-sm text-gray-400">
                            ${{transaction.created_at}}
                        </td>
                        <td class="px-4 py-3">
                            <span class="status-badge status-${{transaction.status === 'succeeded' ? 'active' : 'inactive'}}">
                                <i class="fas fa-${{transaction.status === 'succeeded' ? 'check' : 'clock'}}"></i>
                                ${{transaction.status}}
                            </span>
                        </td>
                    </tr>
                `).join('');
            }}
            
            // Refresh transactions
            function refreshTransactions() {{
                loadFinancialData();
            }}

            async function syncAllStreamers() {{
                if (!confirm('This will sync balances for all streamers. Continue?')) return;
                
                const button = event.target;
                const originalHTML = button.innerHTML;
                button.innerHTML = '<i class="fas fa-spinner fa-spin mr-2"></i>Syncing...';
                button.disabled = true;
                
                try {{
                    const response = await fetch('/api/admin/sync-all-balances', {{
                        method: 'POST',
                        headers: {{ 'Content-Type': 'application/json' }}
                    }});
                    
                    const data = await response.json();
                    
                    if (response.ok) {{
                        alert('Successfully synced ' + data.streamers_synced + ' streamers. Total revenue updated to: $' + (data.total_revenue_cents / 100).toFixed(2));
                        location.reload();
                    }} else {{
                        alert(data.detail || 'Failed to sync balances');
                    }}
                }} catch (error) {{
                    console.error('Error:', error);
                    alert('Failed to sync balances');
                }} finally {{
                    button.innerHTML = originalHTML;
                    button.disabled = false;
                }}
            }}
            
            async function approveWithdrawal(withdrawalId) {{
                if (!confirm('Are you sure you want to approve this withdrawal?')) return;
                
                try {{
                    const response = await fetch('/api/admin/withdrawals/' + withdrawalId + '/approve', {{
                        method: 'POST',
                        headers: {{ 'Content-Type': 'application/json' }}
                    }});
                    
                    if (response.ok) {{
                        location.reload();
                    }} else {{
                        alert('Failed to approve withdrawal');
                    }}
                }} catch (error) {{
                    console.error('Error:', error);
                    alert('Failed to approve withdrawal');
                }}
            }}
            
            async function rejectWithdrawal(withdrawalId) {{
                const reason = prompt('Reason for rejection (optional):');
                if (reason === null) return;
                
                try {{
                    const response = await fetch('/api/admin/withdrawals/' + withdrawalId + '/reject', {{
                        method: 'POST',
                        headers: {{ 'Content-Type': 'application/json' }},
                        body: JSON.stringify({{ notes: reason }})
                    }});
                    
                    if (response.ok) {{
                        location.reload();
                    }} else {{
                        alert('Failed to reject withdrawal');
                    }}
                }} catch (error) {{
                    console.error('Error:', error);
                    alert('Failed to reject withdrawal');
                }}
            }}
        </script>
    </body>
    </html>
    """

@app.get("/{username}", response_class=HTMLResponse)
async def streamer_public_page(username: str, request: Request, db: AsyncSession = Depends(get_db)):
    streamer = None
    settings = None
    queue = []
    stats = {}
    current_user = None
    
    # Check for current user session (optional - don't fail if not authenticated)
    try:
        session_token = request.cookies.get("session_token")
        if session_token and DB_AVAILABLE and db:
            session_result = await db.execute(
                select(UserSession).where(
                    and_(
                        UserSession.session_token == session_token,
                        UserSession.expires_at > datetime.utcnow()
                    )
                ).options(selectinload(UserSession.user))
            )
            session = session_result.scalar_one_or_none()
            if session and session.user:
                current_user = session.user
                logger.info(f"Authenticated user {current_user.username} viewing {username}'s page")
    except Exception as e:
        logger.warning(f"Error checking authentication: {e}")
        # Continue without authentication - this is optional
        pass
    
    # Log database availability for debugging
    logger.info(f"Accessing streamer page for '{username}', DB_AVAILABLE: {DB_AVAILABLE}")
    
    if DB_AVAILABLE and db:
        try:
            result = await db.execute(
                select(User).where(
                    and_(User.username == username.lower(), User.role == "streamer")
                ).options(selectinload(User.streamer_settings))
            )
            streamer = result.scalar_one_or_none()
            
            if not streamer:
                raise HTTPException(status_code=404, detail="Streamer not found")
            
            settings = streamer.streamer_settings
            
            queue_result = await db.execute(
                select(SongRequest).where(
                    and_(
                        SongRequest.streamer_id == streamer.id,
                        SongRequest.status == "pending"
                    )
                ).order_by(SongRequest.priority_score.desc(), SongRequest.created_at.asc())
            )
            queue_requests = queue_result.scalars().all()
            
            for req in queue_requests:
                eta = await calculate_queue_eta(
                    str(streamer.id),
                    str(req.id),
                    settings.avg_song_seconds if settings else 210,
                    db
                )
                queue.append({
                    "id": str(req.id),
                    "track_name": req.track_name,
                    "artist_name": req.artist_name,
                    "submitter_display": req.submitter_display,
                    "is_paid": req.is_paid,
                    "amount_cents": req.total_amount_cents,
                    "eta_seconds": eta,
                    "platform": req.platform,
                    "thumbnail_url": req.thumbnail_url
                })
            
            follower_count = await db.scalar(
                select(func.count(UserFollow.id)).where(UserFollow.following_id == streamer.id)
            )
            
            stats = {
                "followers": follower_count,
                "total_requests": streamer.lifetime_requests_received,
                "queue_size": len(queue)
            }
            
            twitch_status = await check_twitch_live_status(streamer.twitch_username) if streamer.twitch_username else {"is_live": False}
            streamer.is_live = twitch_status["is_live"]
            if twitch_status["is_live"]:
                await db.commit()
        except Exception as e:
            logger.error(f"Database error while processing streamer '{username}': {e}")
            # Set streamer to None to trigger fallback logic
            streamer = None
    
    if not DB_AVAILABLE or not streamer:
        # Fallback to memory cache when database is unavailable
        for user_id, user_data in memory_cache["users"].items():
            if (user_data.get("username", "").lower() == username.lower() and 
                user_data.get("role") == "streamer"):
                # Create a mock streamer object with the necessary attributes
                class MockStreamer:
                    def __init__(self, data):
                        self.id = data.get("id")
                        self.username = data.get("username")
                        self.display_name = data.get("display_name", username)
                        self.bio = data.get("bio", "")
                        self.avatar_url = data.get("avatar_url")
                        self.twitch_username = data.get("twitch_username")
                        self.youtube_username = data.get("youtube_username")
                        self.tiktok_username = data.get("tiktok_username")
                        self.stream_url = data.get("stream_url")
                        self.is_live = data.get("is_live", False)
                        self.lifetime_requests_received = data.get("lifetime_requests_received", 0)
                        self.streamer_settings = None
                
                streamer = MockStreamer(user_data)
                
                # Create mock settings
                settings_data = memory_cache["settings"].get(user_id, {})
                class MockSettings:
                    def __init__(self, data):
                        self.accepting_requests = data.get("accepting_requests", True)
                        self.avg_song_seconds = data.get("avg_song_seconds", 210)
                        self.min_tip_amount_cents = data.get("min_tip_amount_cents", 100)
                
                settings = MockSettings(settings_data)
                
                # Get queue from memory cache
                queue_data = memory_cache["queue"].get(user_id, [])
                for req_id, priority in queue_data:
                    req_data = memory_cache["requests"].get(req_id, {})
                    if req_data:
                        queue.append({
                            "id": req_id,
                            "track_name": req_data.get("track_name", "Unknown Track"),
                            "artist_name": req_data.get("artist_name", "Unknown Artist"),
                            "submitter_display": req_data.get("submitter_display", "Anonymous"),
                            "is_paid": req_data.get("is_paid", False),
                            "amount_cents": req_data.get("total_amount_cents", 0),
                            "eta_seconds": 0,  # Simplified ETA calculation
                            "platform": req_data.get("platform", "spotify"),
                            "thumbnail_url": req_data.get("thumbnail_url")
                        })
                
                stats = {
                    "followers": 0,  # Not available in memory cache
                    "total_requests": streamer.lifetime_requests_received,
                    "queue_size": len(queue)
                }
                break
        
        # If no user found in memory cache, create a minimal fallback
        if not streamer:
            class MockStreamer:
                def __init__(self):
                    self.id = "unknown"
                    self.username = username
                    self.display_name = username.title()
                    self.bio = f"Welcome to {username.title()}'s music stream!"
                    self.avatar_url = f"https://api.dicebear.com/7.x/avataaars/svg?seed={username}"
                    self.twitch_username = None
                    self.youtube_username = None
                    self.tiktok_username = None
                    self.stream_url = None
                    self.is_live = False
                    self.lifetime_requests_received = 0
                    self.streamer_settings = None
            
            streamer = MockStreamer()
            
            class MockSettings:
                def __init__(self):
                    self.accepting_requests = False  # Default to not accepting when no data
                    self.avg_song_seconds = 210
                    self.min_tip_amount_cents = 100
            
            settings = MockSettings()
            queue = []
            stats = {
                "followers": 0,
                "total_requests": 0,
                "queue_size": 0
            }
    
    if not streamer:
        raise HTTPException(status_code=404, detail="Streamer not found")
    
    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{streamer.display_name} - streambeatz</title>
    <link rel="icon" type="image/x-icon" href="/favicon.ico">
    <meta name="description" content="Request songs for {streamer.display_name}'s stream. Join the music party!">
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css" rel="stylesheet">
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&display=swap');
        
        * {{ font-family: 'Inter', sans-serif; }}
        body {{ background: #0a0a0a; color: #ffffff; }}
        
        .glass {{
            background: rgba(255, 255, 255, 0.05);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(255, 255, 255, 0.1);
        }}
        
        .animated-gradient {{
            background: linear-gradient(-45deg, #ee7752, #e73c7e, #23a6d5, #23d5ab);
            background-size: 400% 400%;
            animation: gradient 15s ease infinite;
        }}
        
        @keyframes gradient {{
            0% {{ background-position: 0% 50%; }}
            50% {{ background-position: 100% 50%; }}
            100% {{ background-position: 0% 50%; }}
        }}
        
        .song-card {{
            transition: all 0.3s ease;
        }}
        
        .song-card:hover {{
            transform: translateX(5px);
            background: rgba(139, 92, 246, 0.1);
        }}
        
        .search-result {{
            transition: all 0.3s ease;
        }}
        
        .search-result:hover {{
            background: rgba(139, 92, 246, 0.2);
        }}
        
        .live-indicator {{
            animation: pulse 2s ease-in-out infinite;
        }}
        
        @keyframes pulse {{
            0%, 100% {{ opacity: 1; }}
            50% {{ opacity: 0.5; }}
        }}
        
        .tip-button {{
            transition: all 0.3s ease;
        }}
        
        .tip-button:hover {{
            transform: scale(1.05);
            box-shadow: 0 5px 20px rgba(139, 92, 246, 0.5);
        }}
        
        .platform-tab {{
            transition: all 0.3s ease;
        }}
        
        .platform-tab.active {{
            background: rgba(139, 92, 246, 0.2);
            border-bottom: 2px solid #8b5cf6;
        }}
        
        .queue-item-enter {{
            animation: slideIn 0.3s ease;
        }}
        
        @keyframes slideIn {{
            from {{
                opacity: 0;
                transform: translateX(-20px);
            }}
            to {{
                opacity: 1;
                transform: translateX(0);
            }}
        }}
    </style>
</head>
<body>
    <nav class="glass fixed top-0 w-full z-50">
        <div class="container mx-auto px-6 py-4">
            <div class="flex items-center justify-between">
                <a href="/" class="flex items-center space-x-3">
                    <div class="w-10 h-10 animated-gradient rounded-lg flex items-center justify-center">
                        <i class="fas fa-music text-white"></i>
                    </div>
                    <span class="text-2xl font-bold">streambeatz</span>
                </a>
                
                <div class="flex items-center space-x-4">
                    {f'''
                    <div class="flex items-center space-x-3">
                        <span class="text-sm text-gray-300">Welcome, {current_user.display_name or current_user.username}!</span>
                        <a href="/dashboard" class="glass px-4 py-2 rounded-lg hover:bg-white/10 transition">
                            Dashboard
                        </a>
                        <a href="/logout" class="px-4 py-2 bg-red-600 hover:bg-red-700 rounded-lg text-white font-medium transition">
                            Logout
                        </a>
                    </div>
                    ''' if current_user else '''
                    <a href="/login" class="glass px-4 py-2 rounded-lg hover:bg-white/10 transition">
                        Sign In
                    </a>
                    <a href="/register" class="animated-gradient px-4 py-2 rounded-lg text-white font-medium">
                        Sign Up
                    </a>
                    '''}
                </div>
            </div>
        </div>
    </nav>
    
    <header class="pt-24 pb-8">
        <div class="container mx-auto px-6">
            <div class="glass rounded-2xl p-8">
                <div class="flex flex-col md:flex-row items-center md:items-start gap-8">
                    <img src="{streamer.avatar_url or f"https://api.dicebear.com/7.x/avataaars/svg?seed={streamer.username}"}" 
                         alt="{streamer.display_name}" 
                         class="w-32 h-32 rounded-full ring-4 ring-purple-500">
                    
                    <div class="flex-1 text-center md:text-left">
                        <div class="flex items-center justify-center md:justify-start gap-3 mb-2">
                            <h1 class="text-3xl font-bold">{streamer.display_name}</h1>
                            {f'<span class="px-3 py-1 bg-green-600 rounded-full text-sm font-medium flex items-center"><div class="w-2 h-2 bg-white rounded-full mr-2 live-indicator"></div>LIVE</span>' if streamer.is_live else ''}
                        </div>
                        
                        <p class="text-gray-400 mb-4">@{streamer.username}</p>
                        
                        {f'<p class="text-gray-300 mb-6 max-w-2xl">{streamer.bio}</p>' if streamer.bio else ''}
                        
                        <!-- Social Links -->
                        <div class="flex flex-wrap items-center justify-center md:justify-start gap-3 mb-6">
                            {f'<a href="https://twitch.tv/{streamer.twitch_username}" target="_blank" class="flex items-center gap-2 px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg text-sm font-medium transition-all duration-200 hover:scale-105"><i class="fab fa-twitch"></i>Twitch</a>' if streamer.twitch_username else ''}
                            {f'<a href="https://youtube.com/@{streamer.youtube_username}" target="_blank" class="flex items-center gap-2 px-4 py-2 bg-red-600 hover:bg-red-700 rounded-lg text-sm font-medium transition-all duration-200 hover:scale-105"><i class="fab fa-youtube"></i>YouTube</a>' if streamer.youtube_username else ''}
                            {f'<a href="https://tiktok.com/@{streamer.tiktok_username}" target="_blank" class="flex items-center gap-2 px-4 py-2 bg-black hover:bg-gray-800 rounded-lg text-sm font-medium transition-all duration-200 hover:scale-105"><i class="fab fa-tiktok"></i>TikTok</a>' if streamer.tiktok_username else ''}
                            {f'<a href="{streamer.stream_url}" target="_blank" class="flex items-center gap-2 px-4 py-2 bg-blue-600 hover:bg-blue-700 rounded-lg text-sm font-medium transition-all duration-200 hover:scale-105"><i class="fas fa-external-link-alt"></i>Stream</a>' if getattr(streamer, 'stream_url', None) else ''}
                        </div>
                        
                        <div class="flex flex-wrap items-center justify-center md:justify-start gap-6 text-sm">
                            <div>
                                <span class="text-2xl font-bold text-purple-400">{stats['followers']}</span>
                                <span class="text-gray-400 ml-1">followers</span>
                            </div>
                            <div>
                                <span class="text-2xl font-bold text-blue-400">{stats['total_requests']}</span>
                                <span class="text-gray-400 ml-1">songs played</span>
                            </div>
                            <div>
                                <span class="text-2xl font-bold text-green-400">{stats['queue_size']}</span>
                                <span class="text-gray-400 ml-1">in queue</span>
                            </div>
                        </div>
                        
                        <div class="flex flex-wrap gap-3 mt-6 justify-center md:justify-start">
                            {f'<a href="https://twitch.tv/{streamer.twitch_username}" target="_blank" class="glass px-4 py-2 rounded-lg hover:bg-white/10 transition"><i class="fab fa-twitch mr-2"></i>Twitch</a>' if streamer.twitch_username else ''}
                            {f'<a href="https://youtube.com/@{streamer.youtube_username}" target="_blank" class="glass px-4 py-2 rounded-lg hover:bg-white/10 transition"><i class="fab fa-youtube mr-2"></i>YouTube</a>' if streamer.youtube_username else ''}
                            {f'''
                            <button onclick="followStreamer()" class="animated-gradient px-4 py-2 rounded-lg text-white font-medium">
                                <i class="fas fa-heart mr-2"></i>Follow
                            </button>
                            ''' if not current_user or str(current_user.id) != str(streamer.id) else '''
                            <a href="/dashboard" class="glass px-4 py-2 rounded-lg hover:bg-white/10 transition">
                                <i class="fas fa-cog mr-2"></i>Manage Profile
                            </a>
                            '''}
                        </div>
                    </div>
                    
                    <div class="text-center">
                        <img src="/api/qr/{streamer.username}" alt="QR Code" class="w-32 h-32 mb-2 bg-white p-2 rounded-lg">
                        <p class="text-xs text-gray-400">Scan to request</p>
                    </div>
                </div>
            </div>
        </div>
    </header>
    
    <main class="container mx-auto px-6 pb-12">
        <div class="grid grid-cols-1 lg:grid-cols-3 gap-8">
            <div class="lg:col-span-2">
                {f'''
                <div class="glass rounded-xl p-6 mb-6">
                    <h2 class="text-2xl font-bold mb-6">Request a Song</h2>
                    
                    <div class="flex gap-2 mb-6">
                        <button onclick="selectPlatform('spotify')" class="platform-tab active flex-1 py-2 rounded-lg transition">
                            <i class="fab fa-spotify mr-2"></i>Spotify
                        </button>
                        <button onclick="selectPlatform('youtube')" class="platform-tab flex-1 py-2 rounded-lg transition">
                            <i class="fab fa-youtube mr-2"></i>YouTube
                        </button>
                        <button onclick="selectPlatform('custom')" class="platform-tab flex-1 py-2 rounded-lg transition">
                            <i class="fas fa-link mr-2"></i>Custom
                        </button>
                    </div>
                    
                    <div id="spotifyTab" class="platform-content">
                        <div class="relative mb-4">
                            <i class="fas fa-search absolute left-4 top-1/2 transform -translate-y-1/2 text-gray-400"></i>
                            <input type="text" id="searchInput" placeholder="Search for songs, artists, or albums..." 
                                   class="w-full pl-12 pr-4 py-3 glass rounded-lg focus:outline-none focus:ring-2 focus:ring-purple-500">
                        </div>
                        
                        <div id="searchResults" class="space-y-2 mb-6 max-h-64 overflow-y-auto"></div>
                    </div>
                    
                    <div id="youtubeTab" class="platform-content hidden">
                        <div class="relative mb-4">
                            <i class="fab fa-youtube absolute left-4 top-1/2 transform -translate-y-1/2 text-gray-400"></i>
                            <input type="text" id="youtubeUrl" placeholder="Paste YouTube URL here..." 
                                   class="w-full pl-12 pr-4 py-3 glass rounded-lg focus:outline-none focus:ring-2 focus:ring-purple-500">
                        </div>
                        <button onclick="fetchYouTubeInfo()" class="w-full py-3 bg-red-600 hover:bg-red-700 rounded-lg font-medium transition">
                            <i class="fas fa-plus mr-2"></i>Add YouTube Video
                        </button>
                    </div>
                    
                    <div id="customTab" class="platform-content hidden">
                        <div class="space-y-4">
                            <!-- Upload Section -->
                            <div class="border-2 border-dashed border-gray-600 rounded-lg p-6 text-center" id="uploadDropZone">
                                <input type="file" id="customAudioFile" accept=".mp3,.wav,.m4a,.ogg,.flac,.aac" class="hidden">
                                <i class="fas fa-cloud-upload-alt text-4xl text-gray-400 mb-3"></i>
                                <p class="text-gray-300 mb-2">Drop audio file here or click to browse</p>
                                <p class="text-xs text-gray-500">MP3, WAV, M4A, OGG, FLAC, AAC • Max 50MB • Max 5 minutes</p>
                                <button onclick="document.getElementById('customAudioFile').click()" 
                                        class="mt-3 px-4 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg text-sm font-medium transition">
                                    <i class="fas fa-folder-open mr-2"></i>Choose File
                                </button>
                            </div>
                            
                            <!-- Upload Progress -->
                            <div id="uploadProgress" class="hidden">
                                <div class="flex items-center justify-between mb-2">
                                    <span class="text-sm text-gray-300">Uploading...</span>
                                    <span id="uploadPercent" class="text-sm text-gray-300">0%</span>
                                </div>
                                <div class="w-full bg-gray-700 rounded-full h-2">
                                    <div id="uploadProgressBar" class="bg-purple-600 h-2 rounded-full transition-all duration-300" style="width: 0%"></div>
                                </div>
                            </div>
                            
                            <!-- Uploaded File Info -->
                            <div id="uploadedFileInfo" class="hidden glass rounded-lg p-4">
                                <div class="flex items-center gap-3">
                                    <div class="w-12 h-12 bg-purple-600/20 rounded-lg flex items-center justify-center">
                                        <i class="fas fa-music text-purple-400"></i>
                                    </div>
                                    <div class="flex-1">
                                        <div id="uploadedTitle" class="font-semibold"></div>
                                        <div id="uploadedArtist" class="text-sm text-gray-400"></div>
                                        <div class="flex items-center gap-3 text-xs text-gray-500">
                                            <span id="uploadedDuration"></span>
                                            <span>•</span>
                                            <span id="uploadedSize"></span>
                                        </div>
                                    </div>
                                    <button onclick="clearCustomUpload()" class="text-gray-400 hover:text-white">
                                        <i class="fas fa-times"></i>
                                    </button>
                                </div>
                            </div>
                            
                        </div>
                    </div>
                    
                    <div id="selectedTrack" class="hidden glass rounded-lg p-4 mb-6">
                        <div class="flex items-center gap-4">
                            <img id="trackThumb" src="" alt="" class="w-16 h-16 rounded-lg" onerror="this.onerror=null; this.src='data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHdpZHRoPSI0OCIgaGVpZ2h0PSI0OCIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiIGNsYXNzPSJ0ZXh0LXB1cnBsZS00MDAiPjxjaXJjbGUgY3g9IjEyIiBjeT0iMTIiIHI9IjEwIi8+PHBhdGggZD0iTTkgMTJsLTEgNFY4YTUgNSAwIDAgMSA1LTVtNCA2VjZhNCA0IDAgMCAwLTQtNCIvPjwvc3ZnPg==';" loading="lazy">
                            <div class="flex-1">
                                <div id="trackName" class="font-semibold"></div>
                                <div id="trackArtist" class="text-sm text-gray-400"></div>
                                <div id="trackDuration" class="text-xs text-gray-500"></div>
                            </div>
                            <button onclick="clearSelection()" class="text-gray-400 hover:text-white">
                                <i class="fas fa-times"></i>
                            </button>
                        </div>
                    </div>
                    
                    <div class="space-y-4">
                        <input type="text" id="submitterName" placeholder="Your name (required)" maxlength="40"
                               class="w-full px-4 py-3 glass rounded-lg focus:outline-none focus:ring-2 focus:ring-purple-500">
                        
                        <textarea id="requestNote" placeholder="Add a message (optional)" maxlength="200" rows="2"
                                  class="w-full px-4 py-3 glass rounded-lg focus:outline-none focus:ring-2 focus:ring-purple-500"></textarea>
                        
                        <div class="grid grid-cols-1 md:grid-cols-2 gap-4">
                            <button onclick="submitRequest(false)" 
                                    class="py-3 glass rounded-lg font-medium hover:bg-white/10 transition">
                                <i class="fas fa-music mr-2"></i>Request for Free
                            </button>
                            
                            <div class="relative">
                                <button onclick="showTipOptions()" 
                                        class="tip-button w-full py-3 animated-gradient rounded-lg font-medium text-white">
                                    <i class="fas fa-rocket mr-2"></i>Priority Request with Tip
                                </button>
                            </div>
                        </div>
                        
                        <div id="tipOptions" class="hidden space-y-3">
                            <p class="text-sm text-gray-400 text-center">Select tip amount to boost priority:</p>
                            <div class="grid grid-cols-4 gap-2">
                                <button onclick="selectTip(1)" class="tip-amount glass rounded-lg py-2 hover:bg-purple-600/20 transition">$1</button>
                                <button onclick="selectTip(5)" class="tip-amount glass rounded-lg py-2 hover:bg-purple-600/20 transition">$5</button>
                                <button onclick="selectTip(10)" class="tip-amount glass rounded-lg py-2 hover:bg-purple-600/20 transition">$10</button>
                                <button onclick="selectTip(20)" class="tip-amount glass rounded-lg py-2 hover:bg-purple-600/20 transition">$20</button>
                            </div>
                            <div class="flex gap-2">
                                <input type="number" id="customTip" placeholder="Custom amount" min="{settings.min_tip_amount_cents / 100 if settings else 1}" step="0.01"
                                       class="flex-1 px-4 py-2 glass rounded-lg focus:outline-none focus:ring-2 focus:ring-purple-500">
                                <button onclick="submitRequest(true)" class="px-6 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg font-medium transition">
                                    Submit with Tip
                                </button>
                            </div>
                        </div>
                    </div>
                </div>
                ''' if not settings or settings.accepting_requests else f'''
                <div class="glass rounded-xl p-8 text-center">
                    <i class="fas fa-pause-circle text-6xl text-gray-600 mb-4"></i>
                    <h2 class="text-2xl font-bold mb-2">Requests Temporarily Paused</h2>
                    <p class="text-gray-400">{streamer.display_name} is not accepting song requests right now. Check back later!</p>
                </div>
                '''}
            </div>
            
            <div>
                <div class="glass rounded-xl p-6 sticky top-24">
                    <div class="flex items-center justify-between mb-6">
                        <h2 class="text-xl font-bold">Current Queue</h2>
                        <span class="text-sm text-gray-400">{len(queue)} songs</span>
                    </div>
                    
                    <div id="queueList" class="space-y-3 max-h-[60vh] overflow-y-auto">
                        {f'''{''.join([f"""
                        <div class="song-card glass rounded-lg p-3 queue-item-enter">
                            <div class="flex items-center gap-3">
                                {f'''<img src="{song["thumbnail_url"]}" alt="" class="w-12 h-12 rounded" onerror="this.onerror=null; this.src='data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHdpZHRoPSI0OCIgaGVpZHRoPSI0OCIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiIGNsYXNzPSJ0ZXh0LXB1cnBsZS00MDAiPjxjaXJjbGUgY3g9IjEyIiBjeT0iMTIiIHI9IjEwIi8+PHBhdGggZD0iTTkgMTJsLTEgNFY4YTUgNSAwIDAgMSA1LTVtNCA2VjZhNCA0IDAgMCAwLTQtNCIvPjwvc3ZnPg==';" loading="lazy">''' if song.get("thumbnail_url") else '<div class="w-12 h-12 bg-purple-600/20 rounded flex items-center justify-center"><i class="fas fa-music text-purple-400"></i></div>'}
                                <div class="flex-1 min-w-0">
                                    <div class="font-medium text-sm truncate">{song['track_name']}</div>
                                    <div class="text-xs text-gray-400 truncate">{song['artist_name']}</div>
                                    <div class="text-xs text-gray-500">by {song['submitter_display']}</div>
                                </div>
                                <div class="text-right">
                                    <div class="text-xs text-gray-400">~{song['eta_seconds'] // 60}m</div>
                                    {f'<div class="text-xs text-green-400">${song["amount_cents"] / 100:.0f}</div>' if song['is_paid'] else ''}
                                </div>
                            </div>
                        </div>
                        """ for i, song in enumerate(queue) if i < 10])}''' if queue else '<p class="text-gray-400 text-center py-8">No songs in queue yet. Be the first!</p>'}
                    </div>
                </div>
            </div>
        </div>
    </main>
    
    <div id="successModal" class="hidden fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4">
        <div class="glass rounded-xl p-8 max-w-md w-full">
            <div class="text-center">
                <i class="fas fa-check-circle text-6xl text-green-500 mb-4"></i>
                <h3 class="text-2xl font-bold mb-2">Request Submitted!</h3>
                <p class="text-gray-400 mb-6">Your song has been added to the queue.</p>
                <button onclick="closeModal()" class="px-6 py-2 bg-purple-600 hover:bg-purple-700 rounded-lg font-medium transition">
                    Awesome!
                </button>
            </div>
        </div>
    </div>
    
    <script>
        let selectedTrack = null;
        let selectedPlatform = 'spotify';
        let selectedTipAmount = 0;
        let ws = null;
        const streamerUsername = '{username}';
        
        // Check for payment success on page load
        document.addEventListener('DOMContentLoaded', async function() {{
            const urlParams = new URLSearchParams(window.location.search);
            const paymentStatus = urlParams.get('payment');
            const requestId = urlParams.get('request');
            
            if (paymentStatus === 'success' && requestId) {{
                // Show verification message
                showPaymentVerificationMessage();
                
                try {{
                    // Verify the payment
                    const response = await fetch(`/api/payments/verify/${{requestId}}`, {{
                        method: 'POST',
                        headers: {{
                            'Content-Type': 'application/json'
                        }}
                    }});
                    
                    const data = await response.json();
                    
                    if (response.ok && data.ok) {{
                        // Payment verified successfully
                        showPaymentSuccessMessage(data.amount_cents);
                        
                        // Clean URL
                        window.history.replaceState({{}}, document.title, window.location.pathname);
                        
                        // Refresh queue after a short delay
                        setTimeout(() => {{
                            if (ws && ws.readyState === WebSocket.OPEN) {{
                                // Queue will be updated via websocket
                            }} else {{
                                // Fallback: reload page
                                window.location.reload();
                            }}
                        }}, 2000);
                    }} else {{
                        // Payment verification failed
                        showPaymentErrorMessage(data.message || 'Payment verification failed');
                    }}
                }} catch (error) {{
                    console.error('Error verifying payment:', error);
                    showPaymentErrorMessage('Failed to verify payment. Please contact support if you were charged.');
                }}
            }} else if (paymentStatus === 'cancel') {{
                // Payment was cancelled
                showPaymentCancelMessage();
                // Clean URL
                window.history.replaceState({{}}, document.title, window.location.pathname);
            }}
        }});
        
        function showPaymentVerificationMessage() {{
            const messageDiv = document.createElement('div');
            messageDiv.id = 'paymentMessage';
            messageDiv.className = 'fixed top-20 left-1/2 transform -translate-x-1/2 z-50 glass rounded-lg p-4 flex items-center space-x-3';
            messageDiv.innerHTML = `
                <div class="animate-spin rounded-full h-5 w-5 border-2 border-purple-500 border-t-transparent"></div>
                <span>Verifying your payment...</span>
            `;
            document.body.appendChild(messageDiv);
        }}
        
        function showPaymentSuccessMessage(amountCents) {{
            const messageDiv = document.getElementById('paymentMessage');
            if (messageDiv) {{
                messageDiv.innerHTML = `
                    <i class="fas fa-check-circle text-green-500 text-xl"></i>
                    <span>Payment of $${{(amountCents / 100).toFixed(2)}} confirmed! Your request has been added to the queue.</span>
                `;
                messageDiv.classList.add('bg-green-500/20', 'border', 'border-green-500/50');
                
                setTimeout(() => {{
                    messageDiv.remove();
                }}, 5000);
            }}
        }}
        
        function showPaymentErrorMessage(message) {{
            const messageDiv = document.getElementById('paymentMessage');
            if (messageDiv) {{
                messageDiv.innerHTML = `
                    <i class="fas fa-exclamation-circle text-red-500 text-xl"></i>
                    <span>${{message}}</span>
                `;
                messageDiv.classList.add('bg-red-500/20', 'border', 'border-red-500/50');
                
                setTimeout(() => {{
                    messageDiv.remove();
                }}, 10000);
            }}
        }}
        
        function showPaymentCancelMessage() {{
            const messageDiv = document.createElement('div');
            messageDiv.className = 'fixed top-20 left-1/2 transform -translate-x-1/2 z-50 glass rounded-lg p-4 flex items-center space-x-3 bg-yellow-500/20 border border-yellow-500/50';
            messageDiv.innerHTML = `
                <i class="fas fa-info-circle text-yellow-500 text-xl"></i>
                <span>Payment cancelled. Your request was not submitted.</span>
            `;
            document.body.appendChild(messageDiv);
            
            setTimeout(() => {{
                messageDiv.remove();
            }}, 5000);
        }}
        
        function connectWebSocket() {{
            const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
            // FIX: Corrected template literal for WebSocket URL
            ws = new WebSocket(`${{protocol}}//${{window.location.host}}/ws/viewer/${{streamerUsername}}`);
            
            ws.onmessage = function(event) {{
                const data = JSON.parse(event.data);
                if (data.type === 'queue_update') {{
                    updateQueueDisplay(data.queue);
                }}
            }};
            
            ws.onclose = function() {{
                setTimeout(connectWebSocket, 3000);
            }};
        }}
        
        function selectPlatform(platform) {{
            selectedPlatform = platform;
            document.querySelectorAll('.platform-tab').forEach(tab => {{
                tab.classList.remove('active');
            }});
            document.querySelectorAll('.platform-content').forEach(content => {{
                content.classList.add('hidden');
            }});
            
            event.target.classList.add('active');
            document.getElementById(platform + 'Tab').classList.remove('hidden');
        }}

    async function fetchYouTubeInfo() {{
        const urlInput = document.getElementById('youtubeUrl');
        const url = urlInput.value.trim();
        if (!url) {{
            alert('Please paste a YouTube URL first.');
            return;
        }}

        const addButton = document.querySelector('#youtubeTab button');
        
        try {{
            addButton.disabled = true;
            addButton.innerHTML = '<i class="fas fa-spinner fa-spin mr-2"></i>Adding Video...';

            const response = await fetch('/api/youtube/info', {{
                method: 'POST',
                headers: {{ 'Content-Type': 'application/json' }},
                body: JSON.stringify({{ url: url }})
            }});

            const data = await response.json();

            if (response.ok && data.ok) {{
                const track = data.video;
                selectTrack({{
                    id: track.track_id,
                    name: track.track_name,
                    artist: track.artist_name,
                    album: 'YouTube',
                    duration_ms: track.duration_ms,
                    thumbnail_url: track.thumbnail_url,
                    platform: 'youtube',
                    platform_url: track.platform_url
                }});
                urlInput.value = '';
            }} else {{
                let errorMessage = 'An unknown error occurred.';
                if (data && data.detail) {{
                    errorMessage = data.detail;
                }} else if (data && data.error) {{
                    errorMessage = data.error;
                }}
                alert(errorMessage);
            }}
        }} catch (error) {{
            console.error('YouTube fetch error:', error);
            alert('A network error occurred while fetching the YouTube video.');
        }} finally {{
            addButton.disabled = false;
            addButton.innerHTML = '<i class="fas fa-plus mr-2"></i>Add YouTube Video';
        }}
    }}
        
        let searchTimeout;
        document.getElementById('searchInput')?.addEventListener('input', function() {{
            clearTimeout(searchTimeout);
            const query = this.value;
            if (query.length < 2) {{
                document.getElementById('searchResults').innerHTML = '';
                return;
            }}
            searchTimeout = setTimeout(() => searchSpotify(query), 300);
        }});
        
        async function searchSpotify(query) {{
            try {{
                // FIX: Corrected template literal for Spotify search
                const response = await fetch(`/api/spotify/search?q=${{encodeURIComponent(query)}}`);
                const data = await response.json();
                const resultsDiv = document.getElementById('searchResults');
                resultsDiv.innerHTML = '';
                data.tracks?.forEach(track => {{
                    const div = document.createElement('div');
                    div.className = 'search-result glass rounded-lg p-3 cursor-pointer';
                    // FIX: Corrected template literals for image src and track details
                    div.innerHTML = `
                        <div class="flex items-center gap-3">
                            <img src="${{track.thumbnail_url}}" 
                                 alt="${{track.album}}" 
                                 class="w-12 h-12 rounded"
                                 onerror="this.onerror=null; this.src='data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHdpZHRoPSI0OCIgaGVpZ2h0PSI0OCIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiIGNsYXNzPSJ0ZXh0LXB1cnBsZS00MDAiPjxjaXJjbGUgY3g9IjEyIiBjeT0iMTIiIHI9IjEwIi8+PHBhdGggZD0iTTkgMTJsLTEgNFY4YTUgNSAwIDAgMSA1LTVtNCA2VjZhNCA0IDAgMCAwLTQtNCIvPjwvc3ZnPg==';"
                                 loading="lazy">
                            <div class="flex-1">
                                <div class="font-medium">${{track.name}}</div>
                                <div class="text-sm text-gray-400">${{track.artist}} • ${{track.album}}</div>
                                <div class="text-xs text-gray-500">${{Math.floor(track.duration_ms / 60000)}}:${{String(Math.floor((track.duration_ms % 60000) / 1000)).padStart(2, '0')}}</div>
                            </div>
                        </div>
                    `;
                    div.onclick = () => selectTrack(track);
                    resultsDiv.appendChild(div);
                }});
            }} catch (error) {{
                console.error('Search error:', error);
            }}
        }}
        
        function selectTrack(track) {{
            selectedTrack = {{
                track_id: track.id,
                track_name: track.name,
                artist_name: track.artist,
                album_name: track.album || 'YouTube',
                duration_ms: track.duration_ms,
                platform: track.platform || 'spotify',
                platform_url: track.platform_url,
                thumbnail_url: track.thumbnail_url,
                is_explicit: track.explicit || false,
                genres: []
            }};
            document.getElementById('selectedTrack').classList.remove('hidden');
            document.getElementById('trackName').textContent = track.name;
            document.getElementById('trackArtist').textContent = track.artist;
            
            // Hide uploaded file info to avoid visual duplication
            document.getElementById('uploadedFileInfo').classList.add('hidden');
            // FIX: Corrected template literal for track duration
            document.getElementById('trackDuration').textContent = `${{Math.floor(track.duration_ms / 60000)}}:${{String(Math.floor((track.duration_ms % 60000) / 1000)).padStart(2, '0')}}`;
            document.getElementById('trackThumb').src = track.thumbnail_url || 'data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHdpZHRoPSI0OCIgaGVpZ2h0PSI0OCIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIiBzdHJva2U9ImN1cnJlbnRDb2xvciIgc3Ryb2tlLXdpZHRoPSIyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiIGNsYXNzPSJ0ZXh0LXB1cnBsZS00MDAiPjxjaXJjbGUgY3g9IjEyIiBjeT0iMTIiIHI9IjEwIi8+PHBhdGggZD0iTTkgMTJsLTEgNFY4YTUgNSAwIDAgMSA1LTVtNCA2VjZhNCA0IDAgMCAwLTQtNCIvPjwvc3ZnPg==';
            document.getElementById('searchResults').innerHTML = '';
            const searchInput = document.getElementById('searchInput');
            if (searchInput) {{
                searchInput.value = '';
            }}
        }}
        
        function clearSelection() {{
            selectedTrack = null;
            document.getElementById('selectedTrack').classList.add('hidden');
        }}
        
        function showTipOptions() {{
            document.getElementById('tipOptions').classList.toggle('hidden');
        }}
        
        function selectTip(amount) {{
            selectedTipAmount = amount;
            document.getElementById('customTip').value = amount;
            document.querySelectorAll('.tip-amount').forEach(btn => {{
                btn.classList.remove('bg-purple-600/20');
            }});
            event.target.classList.add('bg-purple-600/20');
        }}
        
        async function submitRequest(withTip) {{
            if (!selectedTrack) {{
                alert('Please select a song first');
                return;
            }}
            const submitterName = document.getElementById('submitterName').value.trim();
            if (!submitterName) {{
                alert('Please enter your name');
                return;
            }}
            let amountCents = 0;
            if (withTip) {{
                const customAmount = parseFloat(document.getElementById('customTip').value) || selectedTipAmount;
                if (customAmount < {settings.min_tip_amount_cents / 100 if settings else 1}) {{
                    alert(`Minimum tip amount is ${{({settings.min_tip_amount_cents / 100 if settings else 1})}}`);
                    return;
                }}
                amountCents = Math.round(customAmount * 100);
                
                // Show processing fee modal for paid requests
                showProcessingFeeModal(amountCents, submitterName, function() {{
                    actuallySubmitRequest(amountCents, submitterName);
                }});
                return;
            }}
            
            // Free request - submit directly
            actuallySubmitRequest(0, submitterName);
        }}
        
        function showProcessingFeeModal(amountCents, submitterName, onConfirm) {{
            const amount = amountCents / 100;
            const streamerEarnings = Math.round(amountCents * 0.7) / 100;
            const processingFee = amount - streamerEarnings;
            
            const modal = document.createElement('div');
            modal.className = 'fixed inset-0 bg-black/50 backdrop-blur-sm z-50 flex items-center justify-center p-4';
            modal.innerHTML = `
                <div class="glass rounded-xl p-6 max-w-md w-full">
                    <h2 class="text-2xl font-bold mb-4 text-center">Payment Breakdown</h2>
                    
                    <div class="space-y-4 mb-6">
                        <div class="flex justify-between items-center">
                            <span class="text-gray-300">Your Payment:</span>
                            <span class="font-bold text-lg">$${{amount.toFixed(2)}}</span>
                        </div>
                        
                        <div class="border-t border-gray-700 pt-2">
                            <div class="flex justify-between items-center text-sm">
                                <span class="text-gray-400">Streamer receives:</span>
                                <span class="text-green-400 font-medium">$${{streamerEarnings.toFixed(2)}} (70%)</span>
                            </div>
                            <div class="flex justify-between items-center text-sm">
                                <span class="text-gray-400">Processing fee:</span>
                                <span class="text-orange-400 font-medium">$${{processingFee.toFixed(2)}} (30%)</span>
                            </div>
                        </div>
                    </div>
                    
                    <div class="bg-blue-500/20 border border-blue-500/50 rounded-lg p-3 mb-6">
                        <div class="flex items-start space-x-2">
                            <i class="fas fa-info-circle text-blue-400 text-sm mt-0.5"></i>
                            <div class="text-sm text-blue-200">
                                Processing fees help us maintain the platform and provide secure payments.
                            </div>
                        </div>
                    </div>
                    
                    <div class="flex gap-3">
                        <button onclick="this.closest('.fixed').remove()" 
                                class="flex-1 px-4 py-3 bg-gray-600 hover:bg-gray-700 rounded-lg transition font-medium">
                            Cancel
                        </button>
                        <button onclick="this.closest('.fixed').remove(); arguments[0]();" 
                                class="flex-1 px-4 py-3 bg-purple-600 hover:bg-purple-700 rounded-lg transition font-medium"
                                onclick="this.closest('.fixed').remove(); onConfirm();">
                            Continue to Payment
                        </button>
                    </div>
                </div>
            `;
            
            // Fix the onclick for the continue button
            const continueBtn = modal.querySelector('button:last-child');
            continueBtn.onclick = function() {{
                modal.remove();
                onConfirm();
            }};
            
            document.body.appendChild(modal);
        }}
        
        async function actuallySubmitRequest(amountCents, submitterName) {{
            const requestData = {{
                username: '{username}',
                ...selectedTrack,
                submitter_display: submitterName,
                note: document.getElementById('requestNote').value.trim(),
                amount_cents: amountCents
            }};
            try {{
                const response = await fetch('/api/requests', {{
                    method: 'POST',
                    headers: {{ 'Content-Type': 'application/json' }},
                    body: JSON.stringify(requestData)
                }});
                const data = await response.json();
                if (response.ok) {{
                    if (data.checkout_url) {{
                        window.location.href = data.checkout_url;
                    }} else {{
                        document.getElementById('successModal').classList.remove('hidden');
                        clearForm();
                    }}
                }} else {{
                    alert(data.error || 'Error submitting request');
                }}
            }} catch (error) {{
                alert('Error submitting request');
                console.error(error);
            }}
        }}
        
        function clearForm() {{
            selectedTrack = null;
            document.getElementById('selectedTrack').classList.add('hidden');
            document.getElementById('submitterName').value = '';
            document.getElementById('requestNote').value = '';
            document.getElementById('customTip').value = '';
            document.getElementById('tipOptions').classList.add('hidden');
        }}
        
        function closeModal() {{
            document.getElementById('successModal').classList.add('hidden');
        }}
        
        function updateQueueDisplay(queue) {{
            const queueDiv = document.getElementById('queueList');
            if (queue.length === 0) {{
                queueDiv.innerHTML = '<p class="text-gray-400 text-center py-8">No songs in queue yet. Be the first!</p>';
                return;
            }}
            queueDiv.innerHTML = queue.slice(0, 10).map(song => `
                <div class="song-card glass rounded-lg p-3 queue-item-enter">
                    <div class="flex items-center gap-3">
                        ${{song.thumbnail_url ? 
                            // FIX: Corrected template literal
                            `<img src="${{song.thumbnail_url}}" alt="" class="w-12 h-12 rounded">` : 
                            '<div class="w-12 h-12 bg-purple-600/20 rounded flex items-center justify-center"><i class="fas fa-music text-purple-400"></i></div>'
                        }}
                        <div class="flex-1 min-w-0">
                            <div class="font-medium text-sm truncate">${{song.track_name}}</div>
                            <div class="text-xs text-gray-400 truncate">${{song.artist_name}}</div>
                            <div class="text-xs text-gray-500">by ${{song.submitter_display}}</div>
                        </div>
                        <div class="text-right">
                            <div class="text-xs text-gray-400">~${{Math.floor(song.eta_seconds / 60)}}m</div>
                            ${{song.is_paid ? `<div class="text-xs text-green-400">$${{(song.amount_cents / 100).toFixed(0)}}</div>` : ''}}
                        </div>
                    </div>
                </div>
            `).join('');
        }}

        async function followStreamer() {{
            try {{
                const response = await fetch('/api/users/{streamer.id}/follow', {{
                    method: 'POST'
                }});
                
                if (response.status === 401) {{
                    window.location.href = '/login?next=' + encodeURIComponent(window.location.pathname);
                }} else if (response.ok) {{
                    alert('Now following {streamer.display_name}!');
                }}
            }} catch (error) {{
                console.error('Error following streamer:', error);
            }}
        }}
        
        // Custom Audio Upload Functions
        let uploadedCustomAudio = null;
        let currentUploadXHR = null;
        
        // Initialize custom audio functionality
        function initializeCustomAudio() {{
            const fileInput = document.getElementById('customAudioFile');
            const dropZone = document.getElementById('uploadDropZone');
            
            if (fileInput) {{
                fileInput.addEventListener('change', handleFileSelect);
            }}
            
            if (dropZone) {{
                dropZone.addEventListener('dragover', handleDragOver);
                dropZone.addEventListener('drop', handleFileDrop);
                dropZone.addEventListener('dragleave', handleDragLeave);
            }}
            
        }}
        
        function handleDragOver(e) {{
            e.preventDefault();
            e.stopPropagation();
            e.currentTarget.classList.add('border-purple-500', 'bg-purple-500/10');
        }}
        
        function handleDragLeave(e) {{
            e.preventDefault();
            e.stopPropagation();
            e.currentTarget.classList.remove('border-purple-500', 'bg-purple-500/10');
        }}
        
        function handleFileDrop(e) {{
            e.preventDefault();
            e.stopPropagation();
            e.currentTarget.classList.remove('border-purple-500', 'bg-purple-500/10');
            
            const files = e.dataTransfer.files;
            if (files.length > 0) {{
                handleAudioFile(files[0]);
            }}
        }}
        
        function handleFileSelect(e) {{
            const files = e.target.files;
            if (files.length > 0) {{
                handleAudioFile(files[0]);
            }}
        }}
        
        function handleAudioFile(file) {{
            // Validate file type
            const allowedTypes = ['audio/mp3', 'audio/mpeg', 'audio/wav', 'audio/x-wav', 'audio/mp4', 'audio/x-m4a', 'audio/ogg', 'audio/flac', 'audio/aac'];
            const fileExtension = file.name.split('.').pop().toLowerCase();
            const allowedExtensions = ['mp3', 'wav', 'm4a', 'ogg', 'flac', 'aac'];
            
            if (!allowedExtensions.includes(fileExtension)) {{
                alert('Invalid file type. Please upload MP3, WAV, M4A, OGG, FLAC, or AAC files.');
                return;
            }}
            
            // Validate file size (50MB max)
            const maxSize = 50 * 1024 * 1024;
            if (file.size > maxSize) {{
                alert('File too large. Maximum size is 50MB.');
                return;
            }}
            
            // Start upload automatically
            uploadCustomAudio(file);
        }}
        
        function uploadCustomAudio(file) {{
            const formData = new FormData();
            formData.append('file', file);
            formData.append('streamer_username', '{username}');
            
            // Extract title from filename
            const titleWithoutExt = file.name.replace(/\.[^/.]+$/, '');
            formData.append('title', titleWithoutExt);
            
            // Show upload progress
            document.getElementById('uploadDropZone').classList.add('hidden');
            document.getElementById('uploadProgress').classList.remove('hidden');
            
            currentUploadXHR = new XMLHttpRequest();
            
            currentUploadXHR.upload.addEventListener('progress', (e) => {{
                if (e.lengthComputable) {{
                    const percentComplete = Math.round((e.loaded / e.total) * 100);
                    document.getElementById('uploadPercent').textContent = percentComplete + '%';
                    document.getElementById('uploadProgressBar').style.width = percentComplete + '%';
                }}
            }});
            
            currentUploadXHR.addEventListener('load', () => {{
                if (currentUploadXHR.status === 200) {{
                    try {{
                        const response = JSON.parse(currentUploadXHR.responseText);
                        if (response.ok) {{
                            uploadedCustomAudio = response.audio;
                            showUploadedFileInfo(response.audio);
                            // Auto-select the uploaded track
                            selectTrack({{
                                id: response.audio.id,
                                track_id: response.audio.id,
                                name: response.audio.title,
                                track_name: response.audio.title,
                                artist: response.audio.artist || 'Unknown Artist',
                                artist_name: response.audio.artist || 'Unknown Artist',
                                album: 'Custom Upload',
                                album_name: 'Custom Upload',
                                duration_ms: response.audio.duration_ms,
                                thumbnail_url: null,
                                platform: 'custom',
                                platform_url: null
                            }});
                        }} else {{
                            alert('Upload failed: ' + (response.detail || 'Unknown error'));
                            resetUploadUI();
                        }}
                    }} catch (error) {{
                        alert('Upload failed. Please try again.');
                        resetUploadUI();
                    }}
                }} else {{
                    try {{
                        const errorResponse = JSON.parse(currentUploadXHR.responseText);
                        alert('Upload failed: ' + (errorResponse.detail || 'Unknown error'));
                    }} catch {{
                        alert('Upload failed. Please try again.');
                    }}
                    resetUploadUI();
                }}
            }});
            
            currentUploadXHR.addEventListener('error', () => {{
                alert('Upload failed. Please check your connection and try again.');
                resetUploadUI();
            }});
            
            currentUploadXHR.open('POST', '/api/audio/request/upload');
            currentUploadXHR.send(formData);
        }}
        
        function showUploadedFileInfo(audioInfo) {{
            document.getElementById('uploadProgress').classList.add('hidden');
            document.getElementById('uploadedFileInfo').classList.remove('hidden');
            
            document.getElementById('uploadedTitle').textContent = audioInfo.title;
            document.getElementById('uploadedArtist').textContent = audioInfo.artist || 'Unknown Artist';
            document.getElementById('uploadedDuration').textContent = audioInfo.duration_formatted;
            document.getElementById('uploadedSize').textContent = audioInfo.file_size_mb + ' MB';
        }}
        
        function clearCustomUpload() {{
            uploadedCustomAudio = null;
            resetUploadUI();
            clearSelection();
        }}
        
        function resetUploadUI() {{
            document.getElementById('uploadDropZone').classList.remove('hidden');
            document.getElementById('uploadProgress').classList.add('hidden');
            document.getElementById('uploadedFileInfo').classList.add('hidden');
            document.getElementById('customAudioFile').value = '';
            document.getElementById('uploadPercent').textContent = '0%';
            document.getElementById('uploadProgressBar').style.width = '0%';
            
            if (currentUploadXHR) {{
                currentUploadXHR.abort();
                currentUploadXHR = null;
            }}
        }}
        
        
        // Initialize custom audio when page loads
        document.addEventListener('DOMContentLoaded', initializeCustomAudio);
        
        
        connectWebSocket();
    </script>
</body>
</html>
"""

@app.post("/api/requests")
async def create_request(
    request_data: RequestCreate,
    request: Request,
    db: AsyncSession = Depends(get_db),
    current_user: Optional[Dict] = Depends(get_current_user)
):
    ip = request.client.host
    
    if DB_AVAILABLE and db:
        streamer_result = await db.execute(
            select(User).where(
                and_(User.username == request_data.username.lower(), User.role == "streamer")
            ).options(selectinload(User.streamer_settings))
        )
        streamer = streamer_result.scalar_one_or_none()
        if not streamer:
            raise HTTPException(status_code=404, detail="Streamer not found")
        
        # FIX: Increment lifetime requests counter
        streamer.lifetime_requests_received = (streamer.lifetime_requests_received or 0) + 1
        
        settings = streamer.streamer_settings
        if not settings or not settings.accepting_requests:
            raise HTTPException(status_code=403, detail="Streamer not accepting requests")
        
        if request_data.amount_cents > 0 and request_data.amount_cents < settings.min_tip_amount_cents:
            raise HTTPException(
                status_code=400,
                detail=f"Minimum tip amount is ${settings.min_tip_amount_cents / 100:.2f}"
            )
        
        queue_count = await db.scalar(
            select(func.count(SongRequest.id)).where(
                and_(
                    SongRequest.streamer_id == streamer.id,
                    SongRequest.status == "pending"
                )
            )
        )
        if queue_count >= settings.max_queue_size:
            raise HTTPException(status_code=403, detail="Queue is full")
        
        if not settings.allow_explicit and request_data.is_explicit:
            raise HTTPException(status_code=403, detail="Explicit content not allowed")
        
        if request_data.duration_ms > settings.max_song_seconds * 1000:
            raise HTTPException(
                status_code=400,
                detail=f"Song too long. Maximum duration is {settings.max_song_seconds} seconds"
            )
        
        if request_data.duration_ms < settings.min_song_seconds * 1000:
            raise HTTPException(
                status_code=400,
                detail=f"Song too short. Minimum duration is {settings.min_song_seconds} seconds"
            )
        
        if not settings.allow_duplicates:
            recent_cutoff = datetime.utcnow() - timedelta(minutes=settings.duplicate_cooldown_minutes)
            duplicate = await db.scalar(
                select(SongRequest).where(
                    and_(
                        SongRequest.streamer_id == streamer.id,
                        SongRequest.track_id == request_data.track_id,
                        SongRequest.created_at > recent_cutoff,
                        SongRequest.status.in_(["pending", "playing"])
                    )
                )
            )
            if duplicate:
                raise HTTPException(
                    status_code=400,
                    detail=f"This song was recently requested. Please wait {settings.duplicate_cooldown_minutes} minutes"
                )
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    # Check if this is a paid request (but don't mark as paid until payment confirmed)
    requires_payment = request_data.amount_cents > 0
    
    if not requires_payment:
        rate_limit_key = f"free_request:{ip}:{request_data.username}"
        allowed, remaining = await rate_limiter.check_rate_limit(
            rate_limit_key,
            FREE_REQUEST_LIMIT,
            FREE_REQUEST_WINDOW_SECONDS
        )
        if not allowed:
            raise HTTPException(
                status_code=429,
                detail=f"Rate limit exceeded. Free users can request {FREE_REQUEST_LIMIT} songs per day per streamer"
            )
    
    submitter_type = "viewer"
    if current_user:
        if current_user["id"] == str(streamer.id):
            submitter_type = "streamer"
    
    req_id = str(uuid.uuid4())
    now = datetime.utcnow()
    
    # For paid requests, use lower priority until payment is confirmed
    priority = calculate_priority(
        False,  # Always use free priority initially
        0,      # No amount until payment confirmed
        now,
        submitter_type
    )
    
    # Set status based on payment requirement
    request_status = "pending_payment" if requires_payment else "pending"
    
    new_request = SongRequest(
        id=req_id,
        streamer_id=streamer.id,
        track_id=request_data.track_id,
        track_name=request_data.track_name,
        artist_name=request_data.artist_name,
        album_name=request_data.album_name,
        duration_ms=request_data.duration_ms,
        submitter_display=request_data.submitter_display,
        submitter_user_id=current_user["id"] if current_user else None,
        submitter_type=submitter_type,
        is_paid=False,  # Always false until payment confirmed
        total_amount_cents=request_data.amount_cents if requires_payment else 0,
        priority_score=priority,
        platform=request_data.platform,
        platform_url=request_data.platform_url,
        thumbnail_url=request_data.thumbnail_url,
        preview_url=request_data.preview_url,
        note=request_data.note,
        is_explicit=request_data.is_explicit,
        genres=request_data.genres,
        status=request_status  # Set appropriate status
    )
    db.add(new_request)
    await db.commit() # This now saves the new request AND the updated lifetime_requests_received count
    await db.refresh(new_request)
    
    # Only add to queue and notify if it's a free request (paid requests wait for payment)
    if not requires_payment:
        await queue_manager.add_request(str(streamer.id), req_id, priority)
        
        await update_analytics(
            str(streamer.id),
            "request",
            metadata={"is_paid": False, "amount": 0},
            db=db
        )
        
        await broadcast_to_streamer(str(streamer.id), {
            "type": "new_request",
            "request": {
                "id": req_id,
                "track_name": request_data.track_name,
                "artist_name": request_data.artist_name,
                "submitter_display": request_data.submitter_display,
                "is_paid": False,
                "amount_cents": 0,
                "note": request_data.note
            }
        })
    
    if requires_payment:
        line_items = [{
            'price_data': {
                'currency': 'usd',
                'product_data': {
                    'name': f"Song Request: {request_data.track_name}",
                    'description': f"by {request_data.artist_name} for {streamer.display_name}'s stream",
                    'images': [request_data.thumbnail_url] if request_data.thumbnail_url else []
                },
                'unit_amount': request_data.amount_cents,
            },
            'quantity': 1,
        }]
        
        session = stripe.checkout.Session.create(
            payment_method_types=['card', 'cashapp'],
            line_items=line_items,
            mode='payment',
            success_url=f"{BASE_URL}/{request_data.username}?payment=success&request={req_id}",
            cancel_url=f"{BASE_URL}/{request_data.username}?payment=cancel",
            metadata={
                'request_id': req_id,
                'type': 'initial',
                'streamer_id': str(streamer.id)
            },
            payment_intent_data={
                'metadata': {
                    'request_id': req_id,
                    'streamer_username': streamer.username
                }
            }
        )
        
        payment = Payment(
            request_id=new_request.id,
            amount_cents=request_data.amount_cents,
            type="initial",
            status="pending",
            stripe_session_id=session.id
        )
        db.add(payment)
        await db.commit()
        
        return JSONResponse(content={"ok": True, "checkout_url": session.url})
    else:
        position = await queue_manager.get_position(str(streamer.id), req_id)
        eta = await calculate_queue_eta(
            str(streamer.id),
            req_id,
            settings.avg_song_seconds,
            db
        )
        
        return JSONResponse(content={
            "ok": True,
            "message": "Request submitted successfully",
            "request_id": req_id,
            "position": position,
            "eta_seconds": eta
        })

@app.post("/api/requests/{request_id}/vote")
async def vote_on_request(
    request_id: str,
    vote_data: RequestVoteCreate,
    user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        request_result = await db.execute(
            select(SongRequest).where(
                and_(
                    SongRequest.id == request_id,
                    SongRequest.status == "pending"
                )
            )
        )
        song_request = request_result.scalar_one_or_none()
        if not song_request:
            raise HTTPException(status_code=404, detail="Request not found")
        
        existing_vote = await db.execute(
            select(RequestVote).where(
                and_(
                    RequestVote.request_id == request_id,
                    RequestVote.user_id == user["id"]
                )
            )
        )
        if existing_vote.scalar_one_or_none():
            raise HTTPException(status_code=400, detail="Already voted")
        
        vote = RequestVote(
            request_id=request_id,
            user_id=user["id"],
            vote_type=vote_data.vote_type
        )
        db.add(vote)
        
        if vote_data.vote_type == "up":
            song_request.vote_score += 1
        elif vote_data.vote_type == "down":
            song_request.vote_score -= 1
        elif vote_data.vote_type == "skip":
            song_request.skip_votes += 1
            
            settings_result = await db.execute(
                select(StreamerSettings).where(
                    StreamerSettings.user_id == song_request.streamer_id
                )
            )
            settings = settings_result.scalar_one_or_none()
            
            if settings and settings.viewer_can_vote_skip:
                if song_request.skip_votes >= settings.skip_vote_threshold:
                    song_request.status = "skipped"
                    song_request.skip_reason = "vote_skip"
                    song_request.skipped_at = datetime.utcnow()
                    
                    await queue_manager.remove_request(
                        str(song_request.streamer_id),
                        request_id
                    )
                    
                    await broadcast_to_streamer(str(song_request.streamer_id), {
                        "type": "request_skipped",
                        "request_id": request_id,
                        "reason": "Skipped by viewer votes"
                    })
        
        new_priority = calculate_priority(
            song_request.is_paid,
            song_request.total_amount_cents,
            song_request.created_at,
            song_request.submitter_type,
            song_request.vote_score
        )
        song_request.priority_score = new_priority
        
        await db.commit()
        
        await queue_manager.update_priority(
            str(song_request.streamer_id),
            request_id,
            new_priority
        )
        
        return {
            "ok": True,
            "vote_score": song_request.vote_score,
            "skip_votes": song_request.skip_votes
        }
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/requests/{request_id}/play")
async def play_request(
    request_id: str,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(SongRequest).where(
                and_(
                    SongRequest.id == request_id,
                    SongRequest.streamer_id == user["id"],
                    SongRequest.status == "pending"
                )
            )
        )
        req = result.scalar_one_or_none()
        if not req:
            raise HTTPException(status_code=404, detail="Request not found")
        
        req.status = "playing"
        req.started_at = datetime.utcnow()
        req.play_count += 1
        
        # Store values before deletion
        track_id = req.track_id
        track_name = req.track_name
        artist_name = req.artist_name
        duration_ms = req.duration_ms
        platform = req.platform
        platform_url = req.platform_url
        submitter_display = req.submitter_display
        is_paid = req.is_paid
        total_amount_cents = req.total_amount_cents
        
        # Save to PlayedSongs table immediately
        user_id = user["id"]
        if isinstance(user_id, str):
            user_id = uuid.UUID(user_id)
            
        played_song = PlayedSongs(
            user_id=user_id,
            track_id=track_id,
            track_name=track_name,
            artist_name=artist_name,
            duration_ms=duration_ms,
            platform=platform,
            platform_url=platform_url,
            played_at=datetime.utcnow(),
            requester_name=submitter_display,
            tip_amount=total_amount_cents if is_paid else 0
        )
        db.add(played_song)
        logger.info(f"Added played song: {track_name} by {artist_name} for user {user['id']}")
        
        # Delete from queue (both database and queue manager)
        await db.delete(req)
        await db.commit()
        
        # Remove from queue manager to keep it in sync
        await queue_manager.remove_request(str(user["id"]), request_id)
        
        # Try to convert Spotify tracks to YouTube for automatic playback
        youtube_video_id = None
        youtube_search_success = False
        
        if platform == "spotify":
            try:
                # Search YouTube for the Spotify track
                search_query = f"{track_name} {artist_name} official audio"
                search = Search(search_query)
                
                if search.results and len(search.results) > 0:
                    youtube_video_id = search.results[0].video_id
                    youtube_search_success = True
                    logger.info(f"Found YouTube video for Spotify track: {track_name} - {youtube_video_id}")
            except Exception as e:
                logger.error(f"YouTube search failed for {track_name}: {e}")
        elif platform == "youtube":
            # If it's already a YouTube track, use its ID directly
            youtube_video_id = track_id
            youtube_search_success = True
        
        # Broadcast the now playing event with YouTube info if available
        broadcast_data = {
            "type": "now_playing",
            "request": {
                "track_name": track_name,
                "artist_name": artist_name,
                "submitter_display": submitter_display,
                "duration_ms": duration_ms,
                "status": "playing",
                "progress_ms": 0,
                "platform": platform,
                "original_track_id": track_id
            }
        }
        
        # Add YouTube info if we found a match
        if youtube_search_success and youtube_video_id:
            broadcast_data["youtube_video_id"] = youtube_video_id
            broadcast_data["auto_play_youtube"] = True
        
        await broadcast_to_viewers(user["username"], broadcast_data)
        
        # Also broadcast to streamer dashboard
        await broadcast_to_streamer(user["id"], {
            "type": "request_playing",
            "request_id": request_id,
            "youtube_video_id": youtube_video_id if youtube_search_success else None,
            "auto_play_youtube": youtube_search_success
        })
        
        return {
            "ok": True,
            "youtube_found": youtube_search_success,
            "youtube_video_id": youtube_video_id,
            "message": "Playing via YouTube" if youtube_search_success else "YouTube search failed, please play manually"
        }
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/requests/{request_id}/complete")
async def complete_request(
    request_id: str,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(SongRequest).where(
                and_(
                    SongRequest.id == request_id,
                    SongRequest.streamer_id == user["id"],
                    SongRequest.status.in_(["pending", "playing"])
                )
            )
        )
        req = result.scalar_one_or_none()
        if not req:
            raise HTTPException(status_code=404, detail="Request not found")
        
        req.status = "played"
        req.played_at = datetime.utcnow()
        
        # Note: Song was already added to PlayedSongs in play_request endpoint
        
        if req.submitter_user_id:
            submitter_result = await db.execute(
                select(User).where(User.id == req.submitter_user_id)
            )
            submitter = submitter_result.scalar_one_or_none()
            if submitter:
                xp_gained = 10
                if req.is_paid:
                    xp_gained += min(50, req.total_amount_cents // 100)
                
                submitter.viewer_xp += xp_gained
                new_level = (submitter.viewer_xp // 1000) + 1
                if new_level > submitter.viewer_level:
                    submitter.viewer_level = new_level
                    await create_notification(
                        user_id=str(submitter.id),
                        title="Level Up!",
                        message=f"You reached level {new_level}!",
                        notification_type="achievement",
                        icon="fas fa-level-up-alt",
                        db=db
                    )
        
        await db.commit()
        await queue_manager.remove_request(user["id"], request_id)
        
        await broadcast_to_streamer(user["id"], {
            "type": "request_completed",
            "request_id": request_id
        })
        
        return {"ok": True}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/requests/{request_id}/skip")
async def skip_request(
    request_id: str,
    reason: Optional[str] = None,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(SongRequest).where(
                and_(
                    SongRequest.id == request_id,
                    SongRequest.streamer_id == user["id"],
                    SongRequest.status.in_(["pending", "playing"])
                )
            )
        )
        req = result.scalar_one_or_none()
        if not req:
            raise HTTPException(status_code=404, detail="Request not found")
        
        req.status = "skipped"
        req.skip_reason = reason or "manual_skip"
        req.skipped_at = datetime.utcnow()
        
        await db.commit()
        await queue_manager.remove_request(user["id"], request_id)
        
        await update_analytics(
            user["id"],
            "skip",
            db=db
        )
        
        await broadcast_to_streamer(user["id"], {
            "type": "request_skipped",
            "request_id": request_id,
            "reason": reason
        })
        
        return {"ok": True}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.delete("/api/requests/{request_id}")
async def delete_request(
    request_id: str,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(SongRequest).where(
                and_(
                    SongRequest.id == request_id,
                    SongRequest.streamer_id == user["id"],
                    SongRequest.status.in_(["pending", "playing"])
                )
            )
        )
        req = result.scalar_one_or_none()
        if not req:
            raise HTTPException(status_code=404, detail="Request not found")
        
        req.status = "deleted"
        req.skipped_at = datetime.utcnow()
        
        await db.commit()
        await queue_manager.remove_request(user["id"], request_id)
        
        await broadcast_to_streamer(user["id"], {
            "type": "request_deleted",
            "request_id": request_id
        })
        
        return {"ok": True, "message": "Song deleted from queue"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/queue/clear")
async def clear_queue(
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        await db.execute(
            update(SongRequest).where(
                and_(
                    SongRequest.streamer_id == user["id"],
                    SongRequest.status == "pending"
                )
            ).values(
                status="skipped",
                skip_reason="queue_cleared",
                skipped_at=datetime.utcnow()
            )
        )
        await db.commit()
        
        await queue_manager.clear_queue(user["id"])
        
        await broadcast_to_streamer(user["id"], {
            "type": "queue_cleared"
        })
        
        return {"ok": True, "message": "Queue cleared"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.get("/api/queue/{username}")
async def get_public_queue(
    username: str,
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(User).where(
                and_(User.username == username.lower(), User.role == "streamer")
            ).options(selectinload(User.streamer_settings))
        )
        streamer = result.scalar_one_or_none()
        if not streamer:
            raise HTTPException(status_code=404, detail="Streamer not found")
        
        settings = streamer.streamer_settings
        
        requests_result = await db.execute(
            select(SongRequest).where(
                and_(
                    SongRequest.streamer_id == streamer.id,
                    SongRequest.status == "pending"  # This now excludes pending_payment requests
                )
            ).order_by(SongRequest.priority_score.desc(), SongRequest.created_at.asc())
        )
        requests = requests_result.scalars().all()
        
        queue = []
        for req in requests:
            eta = await calculate_queue_eta(
                str(streamer.id),
                str(req.id),
                settings.avg_song_seconds if settings else 210,
                db
            )
            queue.append({
                "id": str(req.id),
                "track_id": req.track_id,
                "track_name": req.track_name,
                "artist_name": req.artist_name,
                "album_name": req.album_name,
                "duration_ms": req.duration_ms,
                "submitter_display": req.submitter_display,
                "is_paid": req.is_paid,
                "amount_cents": req.total_amount_cents,
                "eta_seconds": eta,
                "platform": req.platform,
                "thumbnail_url": req.thumbnail_url,
                "vote_score": req.vote_score,
                "skip_votes": req.skip_votes,
                "position": await queue_manager.get_position(str(streamer.id), str(req.id))
            })
        
        return {
            "ok": True,
            "queue": queue,
            "accepting_requests": settings.accepting_requests if settings else False,
            "settings": {
                "min_tip_amount": settings.min_tip_amount_cents / 100 if settings else 1,
                "max_queue_size": settings.max_queue_size if settings else 100,
                "viewer_can_vote_skip": settings.viewer_can_vote_skip if settings else True,
                "skip_vote_threshold": settings.skip_vote_threshold if settings else 3
            } if settings else {}
        }
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/settings")
async def update_settings(
    settings_data: SettingsUpdate,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(StreamerSettings).where(StreamerSettings.user_id == user["id"])
        )
        settings = result.scalar_one_or_none()
        if not settings:
            settings = StreamerSettings(user_id=user["id"])
            db.add(settings)
        
        for field, value in settings_data.dict(exclude_unset=True).items():
            setattr(settings, field, value)
        
        await db.commit()
        
        await broadcast_to_viewers(user["username"], {
            "type": "settings_update",
            "accepting_requests": settings.accepting_requests
        })
        
        return {"ok": True, "message": "Settings updated"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/profile")
async def update_profile(
    request: Request,
    display_name: Optional[str] = Form(None),
    bio: Optional[str] = Form(None),
    twitch_username: Optional[str] = Form(None),
    youtube_username: Optional[str] = Form(None),
    tiktok_username: Optional[str] = Form(None),
    stream_url: Optional[str] = Form(None),
    favorite_songs: Optional[str] = Form(None),
    avatar: Optional[UploadFile] = File(None),
    banner: Optional[UploadFile] = File(None),
    user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(User).where(User.id == user["id"])
        )
        user_obj = result.scalar_one_or_none()
        if not user_obj:
            raise HTTPException(status_code=404, detail="User not found")
        
        # Update text fields
        if display_name is not None:
            user_obj.display_name = display_name
        if bio is not None:
            user_obj.bio = bio
        if twitch_username is not None:
            # Convert empty strings to None to avoid unique constraint violations
            user_obj.twitch_username = twitch_username if twitch_username else None
        if youtube_username is not None:
            # Convert empty strings to None to avoid unique constraint violations
            user_obj.youtube_username = youtube_username if youtube_username else None
        if tiktok_username is not None:
            # Convert empty strings to None to avoid unique constraint violations
            user_obj.tiktok_username = tiktok_username if tiktok_username else None
        if stream_url is not None:
            user_obj.stream_url = stream_url
        if favorite_songs is not None:
            user_obj.favorite_songs = favorite_songs
        
        # Handle image uploads
        if avatar and avatar.content_type and avatar.content_type.startswith('image/'):
            avatar_content = await avatar.read()
            
            # Validate image size (5MB limit after compression)
            if len(avatar_content) > 5 * 1024 * 1024:
                raise HTTPException(status_code=400, detail="Avatar image too large (max 5MB)")
            
            avatar_base64 = base64.b64encode(avatar_content).decode('utf-8')
            user_obj.avatar_url = f"data:{avatar.content_type};base64,{avatar_base64}"
        
        if banner and banner.content_type and banner.content_type.startswith('image/'):
            banner_content = await banner.read()
            
            # Validate image size (5MB limit after compression)
            if len(banner_content) > 5 * 1024 * 1024:
                raise HTTPException(status_code=400, detail="Banner image too large (max 5MB)")
            
            banner_base64 = base64.b64encode(banner_content).decode('utf-8')
            user_obj.banner_url = f"data:{banner.content_type};base64,{banner_base64}"
        
        user_obj.updated_at = datetime.utcnow()
        await db.commit()
        
        return {"ok": True, "message": "Profile updated"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.get("/api/spotify/search")
async def spotify_search(q: str = Query(..., min_length=2)):
    token = await get_spotify_token()
    if not token:
        raise HTTPException(status_code=503, detail="Spotify API credentials not configured. Please contact the administrator.")
    
    async with httpx.AsyncClient() as client:
        response = await client.get(
            f"https://api.spotify.com/v1/search",
            params={
                "q": q,
                "type": "track",
                "limit": 20
            },
            headers={"Authorization": f"Bearer {token}"}
        )
        
        if response.status_code != 200:
            raise HTTPException(status_code=503, detail="Spotify search failed")
        
        data = response.json()
        
        tracks = []
        for item in data.get("tracks", {}).get("items", []):
            tracks.append({
                "id": item["id"],
                "name": item["name"],
                "artist": ", ".join(a["name"] for a in item["artists"]),
                "album": item["album"]["name"],
                "duration_ms": item["duration_ms"],
                "explicit": item.get("explicit", False),
                "preview_url": item.get("preview_url"),
                "thumbnail_url": item["album"]["images"][0]["url"].replace("http://", "https://") if item["album"]["images"] else None
            })
        
        return {"ok": True, "tracks": tracks}

@app.post("/api/youtube/info")
async def get_youtube_info(data: YouTubeURL): # <-- The change is here
    video_id = extract_youtube_id(data.url) # <-- And here
    if not video_id:
        raise HTTPException(status_code=400, detail="Invalid YouTube URL provided.")
    
    info = await get_youtube_video_info(video_id)
    if not info:
        raise HTTPException(status_code=503, detail="Could not fetch video info from YouTube. Please verify your API key is correct and has not exceeded its quota.")
    
    return {"ok": True, "video": info}

@app.get("/api/youtube/search")
async def search_youtube_for_track(
    track_name: str = Query(..., description="Track name to search"),
    artist_name: str = Query(..., description="Artist name"),
    user: Dict = Depends(require_user)
):
    """Search YouTube for a track by name and artist"""
    try:
        # Combine track and artist for better search results
        search_query = f"{track_name} {artist_name} official audio"
        
        # Use pytube Search
        search = Search(search_query)
        
        if search.results and len(search.results) > 0:
            # Get the first result
            video = search.results[0]
            
            return {
                "ok": True,
                "video_id": video.video_id,
                "title": video.title,
                "channel": video.author,
                "duration": video.length,
                "thumbnail_url": video.thumbnail_url
            }
        else:
            return {
                "ok": False,
                "message": "No YouTube results found for this track"
            }
    except Exception as e:
        logger.error(f"YouTube search error: {e}")
        return {
            "ok": False,
            "message": f"YouTube search failed: {str(e)}"
        }

@app.post("/api/audio/upload")
async def upload_custom_audio(
    file: UploadFile = File(...),
    title: str = Form(...),
    artist: Optional[str] = Form(None),
    current_user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    """Upload a custom audio file for streaming"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Validate file type
    allowed_extensions = {'.mp3', '.wav', '.m4a', '.ogg', '.flac', '.aac'}
    file_extension = os.path.splitext(file.filename or '')[1].lower()
    
    if file_extension not in allowed_extensions:
        raise HTTPException(
            status_code=400, 
            detail=f"Unsupported file format. Allowed: {', '.join(allowed_extensions)}"
        )
    
    # Validate file size (50MB max)
    max_size = 50 * 1024 * 1024  # 50MB
    content = await file.read()
    if len(content) > max_size:
        raise HTTPException(status_code=400, detail="File too large. Maximum size is 50MB")
    
    # Create upload directory structure
    upload_dir = f"uploads/audio/{current_user['id']}"
    os.makedirs(upload_dir, exist_ok=True)
    
    # Generate unique filename
    audio_id = str(uuid.uuid4())
    filename = f"{audio_id}{file_extension}"
    file_path = os.path.join(upload_dir, filename)
    
    # Save file
    with open(file_path, "wb") as f:
        f.write(content)
    
    # Get actual audio duration using mutagen
    duration_ms = 180000  # Default fallback (3 minutes)
    try:
        audio_file = MutagenFile(file_path)
        if audio_file is not None and audio_file.info is not None:
            duration_seconds = audio_file.info.length
            duration_ms = int(duration_seconds * 1000)
        else:
            logger.warning(f"Could not read audio metadata for {file_path}")
    except Exception as e:
        logger.error(f"Error reading audio duration for {file_path}: {e}")
        # Keep default fallback
    
    # Save to database
    custom_audio = CustomAudio(
        user_id=current_user['id'],
        filename=filename,
        original_filename=file.filename or 'unknown',
        title=title,
        artist=artist,
        duration_ms=duration_ms,
        file_size=len(content),
        file_format=file_extension[1:],  # Remove the dot
        file_path=file_path
    )
    
    db.add(custom_audio)
    await db.commit()
    await db.refresh(custom_audio)
    
    return {
        "ok": True,
        "audio": {
            "id": str(custom_audio.id),
            "title": custom_audio.title,
            "artist": custom_audio.artist,
            "duration_ms": custom_audio.duration_ms,
            "file_format": custom_audio.file_format
        }
    }

@app.get("/api/audio/stream/{audio_id}")
async def stream_custom_audio(
    audio_id: str,
    request: Request,
    current_user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    """Stream custom audio file with HTTP Range support for seeking"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Get audio record
    result = await db.execute(
        select(CustomAudio).where(CustomAudio.id == audio_id)
    )
    custom_audio = result.scalar_one_or_none()
    
    if not custom_audio:
        raise HTTPException(status_code=404, detail="Audio file not found")
    
    # Check if file exists
    if not os.path.exists(custom_audio.file_path):
        raise HTTPException(status_code=404, detail="Audio file not found on disk")
    
    # Get file info
    file_size = os.path.getsize(custom_audio.file_path)
    
    # Set appropriate content type
    content_types = {
        'mp3': 'audio/mpeg',
        'wav': 'audio/wav',
        'm4a': 'audio/mp4',
        'ogg': 'audio/ogg',
        'flac': 'audio/flac',
        'aac': 'audio/aac'
    }
    content_type = content_types.get(custom_audio.file_format, 'audio/mpeg')
    
    # Generate ETag for caching
    import hashlib
    etag = hashlib.md5(f"{custom_audio.file_path}-{file_size}".encode()).hexdigest()
    
    # Handle Range requests for seeking support
    range_header = request.headers.get('Range')
    
    if range_header:
        # Parse Range header (e.g., "bytes=1024-2047" or "bytes=1024-")
        try:
            range_match = re.match(r'bytes=(\d+)-(\d*)', range_header)
            if range_match:
                start = int(range_match.group(1))
                end = int(range_match.group(2)) if range_match.group(2) else file_size - 1
                
                # Validate range
                if start >= file_size or end >= file_size or start > end:
                    headers = {
                        'Content-Range': f'bytes */{file_size}',
                        'Accept-Ranges': 'bytes'
                    }
                    return Response(status_code=416, headers=headers)
                
                content_length = end - start + 1
                
                def iter_range():
                    with open(custom_audio.file_path, "rb") as file_like:
                        file_like.seek(start)
                        remaining = content_length
                        while remaining > 0:
                            chunk_size = min(8192, remaining)
                            chunk = file_like.read(chunk_size)
                            if not chunk:
                                break
                            remaining -= len(chunk)
                            yield chunk
                
                headers = {
                    'Content-Type': content_type,
                    'Content-Length': str(content_length),
                    'Content-Range': f'bytes {start}-{end}/{file_size}',
                    'Accept-Ranges': 'bytes',
                    'Content-Disposition': 'inline',
                    'Cache-Control': 'public, max-age=3600',
                    'ETag': f'"{etag}"',
                    'X-Content-Type-Options': 'nosniff'
                }
                
                return StreamingResponse(iter_range(), status_code=206, media_type=content_type, headers=headers)
                
        except Exception as e:
            logger.error(f"Error parsing Range header: {e}")
            # Fall back to full file response
    
    # Return full file response
    def iterfile():
        with open(custom_audio.file_path, "rb") as file_like:
            while True:
                chunk = file_like.read(8192)
                if not chunk:
                    break
                yield chunk
    
    headers = {
        'Content-Type': content_type,
        'Content-Length': str(file_size),
        'Accept-Ranges': 'bytes',
        'Content-Disposition': 'inline',
        'Cache-Control': 'public, max-age=3600',
        'ETag': f'"{etag}"',
        'X-Content-Type-Options': 'nosniff'
    }
    
    return StreamingResponse(iterfile(), media_type=content_type, headers=headers)

@app.get("/api/audio/list")
async def list_custom_audio(
    current_user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    """List user's custom audio files"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Get user's audio files
    result = await db.execute(
        select(CustomAudio)
        .where(CustomAudio.user_id == current_user['id'])
        .order_by(CustomAudio.created_at.desc())
    )
    audio_files = result.scalars().all()
    
    return {
        "ok": True,
        "audio_files": [
            {
                "id": str(audio.id),
                "title": audio.title,
                "artist": audio.artist,
                "duration_ms": audio.duration_ms,
                "file_format": audio.file_format,
                "created_at": audio.created_at.isoformat()
            }
            for audio in audio_files
        ]
    }

@app.delete("/api/audio/{audio_id}")
async def delete_custom_audio(
    audio_id: str,
    current_user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    """Delete a custom audio file"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Get audio record
    result = await db.execute(
        select(CustomAudio).where(
            CustomAudio.id == audio_id,
            CustomAudio.user_id == current_user['id']
        )
    )
    custom_audio = result.scalar_one_or_none()
    
    if not custom_audio:
        raise HTTPException(status_code=404, detail="Audio file not found")
    
    # Delete file from disk
    try:
        if os.path.exists(custom_audio.file_path):
            os.remove(custom_audio.file_path)
    except Exception as e:
        logger.error(f"Failed to delete audio file {custom_audio.file_path}: {e}")
    
    # Delete from database
    await db.delete(custom_audio)
    await db.commit()
    
    return {"ok": True, "message": "Audio file deleted successfully"}

@app.get("/api/audio/streamer/{username}/list")
async def list_streamer_custom_audio(
    username: str,
    db: AsyncSession = Depends(get_db)
):
    """List a streamer's custom audio library for viewers"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Get streamer
    result = await db.execute(
        select(User).where(
            and_(User.username == username.lower(), User.role == "streamer")
        )
    )
    streamer = result.scalar_one_or_none()
    
    if not streamer:
        raise HTTPException(status_code=404, detail="Streamer not found")
    
    # Get streamer's audio files
    result = await db.execute(
        select(CustomAudio)
        .where(CustomAudio.user_id == streamer.id)
        .order_by(CustomAudio.created_at.desc())
    )
    audio_files = result.scalars().all()
    
    return {
        "ok": True,
        "audio_files": [
            {
                "id": str(audio.id),
                "title": audio.title,
                "artist": audio.artist,
                "duration_ms": audio.duration_ms,
                "file_format": audio.file_format
            }
            for audio in audio_files
        ]
    }

@app.post("/api/audio/request/upload")
async def upload_request_audio(
    file: UploadFile = File(...),
    streamer_username: str = Form(...),
    title: Optional[str] = Form(None),
    artist: Optional[str] = Form(None),
    db: AsyncSession = Depends(get_db)
):
    """Upload custom audio for a song request (viewer)"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Get streamer
    result = await db.execute(
        select(User).where(
            and_(User.username == streamer_username.lower(), User.role == "streamer")
        )
    )
    streamer = result.scalar_one_or_none()
    
    if not streamer:
        raise HTTPException(status_code=404, detail="Streamer not found")
    
    # Validate file type
    allowed_extensions = {'.mp3', '.wav', '.m4a', '.ogg', '.flac', '.aac'}
    file_extension = os.path.splitext(file.filename or '')[1].lower()
    
    if file_extension not in allowed_extensions:
        raise HTTPException(
            status_code=400, 
            detail=f"Unsupported file format. Allowed: {', '.join(allowed_extensions)}"
        )
    
    # Validate file size (50MB max)
    max_size = 50 * 1024 * 1024  # 50MB
    content = await file.read()
    if len(content) > max_size:
        raise HTTPException(status_code=400, detail="File too large. Maximum size is 50MB")
    
    # Create upload directory structure for viewer requests
    upload_dir = f"uploads/audio/viewer_requests/{streamer.id}"
    os.makedirs(upload_dir, exist_ok=True)
    
    # Generate unique filename
    audio_id = str(uuid.uuid4())
    filename = f"{audio_id}{file_extension}"
    file_path = os.path.join(upload_dir, filename)
    
    # Save file temporarily
    with open(file_path, "wb") as f:
        f.write(content)
    
    try:
        # Get accurate audio duration using mutagen
        audio_file = MutagenFile(file_path)
        if audio_file is not None and hasattr(audio_file.info, 'length'):
            duration_seconds = audio_file.info.length
        else:
            # Fallback for files mutagen can't read
            duration_seconds = 180  # Default 3 minutes
        
        duration_ms = int(duration_seconds * 1000)
        
        # Validate duration (max 5 minutes)
        if duration_seconds > 300:  # 5 minutes
            os.remove(file_path)
            raise HTTPException(
                status_code=400, 
                detail=f"Audio file is too long. Maximum duration is 5 minutes, your file is {duration_seconds/60:.1f} minutes"
            )
        
        # Extract title from filename if not provided
        if not title:
            title = os.path.splitext(file.filename or 'Unknown')[0]
        
        # Try to extract artist from metadata if not provided
        if not artist and audio_file is not None:
            if 'artist' in audio_file:
                artist = str(audio_file['artist'][0]) if isinstance(audio_file['artist'], list) else str(audio_file['artist'])
            elif 'albumartist' in audio_file:
                artist = str(audio_file['albumartist'][0]) if isinstance(audio_file['albumartist'], list) else str(audio_file['albumartist'])
        
        # Save to database as a temporary viewer upload
        custom_audio = CustomAudio(
            user_id=streamer.id,  # Associated with streamer but marked as viewer upload
            filename=filename,
            original_filename=file.filename or 'unknown',
            title=title,
            artist=artist,
            duration_ms=duration_ms,
            file_size=len(content),
            file_format=file_extension[1:],
            file_path=file_path
        )
        
        db.add(custom_audio)
        await db.commit()
        await db.refresh(custom_audio)
        
        return {
            "ok": True,
            "audio": {
                "id": str(custom_audio.id),
                "title": custom_audio.title,
                "artist": custom_audio.artist,
                "duration_ms": custom_audio.duration_ms,
                "duration_formatted": f"{int(duration_seconds//60)}:{int(duration_seconds%60):02d}",
                "file_format": custom_audio.file_format,
                "file_size_mb": round(len(content) / (1024 * 1024), 2)
            }
        }
        
    except HTTPException:
        raise
    except Exception as e:
        # Clean up file on error
        if os.path.exists(file_path):
            os.remove(file_path)
        logger.error(f"Error processing audio file: {e}")
        raise HTTPException(status_code=500, detail="Failed to process audio file")

@app.get("/api/played-songs")
async def list_played_songs(
    current_user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db),
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0)
):
    """List user's played songs"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Get user's played songs
    user_id = current_user['id']
    if isinstance(user_id, str):
        user_id = uuid.UUID(user_id)
    
    result = await db.execute(
        select(PlayedSongs)
        .where(PlayedSongs.user_id == user_id)
        .order_by(PlayedSongs.played_at.desc())
        .limit(limit)
        .offset(offset)
    )
    played_songs = result.scalars().all()
    
    logger.info(f"Found {len(played_songs)} played songs for user {user_id}")
    
    return {
        "ok": True,
        "played_songs": [
            {
                "id": str(song.id),
                "track_id": song.track_id,
                "track_name": song.track_name,
                "artist_name": song.artist_name,
                "duration_ms": song.duration_ms,
                "platform": song.platform,
                "platform_url": song.platform_url,
                "played_at": song.played_at.isoformat(),
                "requester_name": song.requester_name,
                "tip_amount": song.tip_amount
            }
            for song in played_songs
        ]
    }

@app.post("/api/played-songs")
async def add_played_song(
    song_data: PlayedSongCreate,
    current_user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """Add a song to played songs list with duplicate prevention"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    user_id = current_user['id']
    if isinstance(user_id, str):
        user_id = uuid.UUID(user_id)
    
    # Check for recent duplicate (within last 5 minutes)
    five_minutes_ago = datetime.utcnow() - timedelta(minutes=5)
    
    existing_song = await db.execute(
        select(PlayedSongs).where(
            and_(
                PlayedSongs.user_id == user_id,
                PlayedSongs.track_id == song_data.track_id,
                PlayedSongs.platform == song_data.platform,
                PlayedSongs.played_at > five_minutes_ago
            )
        ).order_by(PlayedSongs.played_at.desc()).limit(1)
    )
    existing_song = existing_song.scalar_one_or_none()
    
    if existing_song:
        # Update existing song's timestamp instead of creating duplicate
        existing_song.played_at = datetime.utcnow()
        # Update other fields that might have changed
        existing_song.track_name = song_data.track_name
        existing_song.artist_name = song_data.artist_name
        existing_song.duration_ms = song_data.duration_ms
        existing_song.platform_url = song_data.platform_url
        existing_song.requester_name = song_data.requester_name
        existing_song.tip_amount = song_data.tip_amount
        
        await db.commit()
        await db.refresh(existing_song)
        
        return {
            "ok": True,
            "action": "updated",
            "played_song": {
                "id": str(existing_song.id),
                "track_id": existing_song.track_id,
                "track_name": existing_song.track_name,
                "artist_name": existing_song.artist_name,
                "platform": existing_song.platform,
                "played_at": existing_song.played_at.isoformat()
            }
        }
    
    # Create new played song record
    played_song = PlayedSongs(
        user_id=user_id,
        track_id=song_data.track_id,
        track_name=song_data.track_name,
        artist_name=song_data.artist_name,
        duration_ms=song_data.duration_ms,
        platform=song_data.platform,
        platform_url=song_data.platform_url,
        requester_name=song_data.requester_name,
        tip_amount=song_data.tip_amount
    )
    
    db.add(played_song)
    await db.commit()
    await db.refresh(played_song)
    
    return {
        "ok": True,
        "action": "created",
        "played_song": {
            "id": str(played_song.id),
            "track_id": played_song.track_id,
            "track_name": played_song.track_name,
            "artist_name": played_song.artist_name,
            "platform": played_song.platform,
            "played_at": played_song.played_at.isoformat()
        }
    }

@app.delete("/api/played-songs/{song_id}")
async def delete_played_song(
    song_id: str,
    current_user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    """Delete a played song from the list"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Get played song record
    result = await db.execute(
        select(PlayedSongs).where(
            PlayedSongs.id == song_id,
            PlayedSongs.user_id == current_user['id']
        )
    )
    played_song = result.scalar_one_or_none()
    
    if not played_song:
        raise HTTPException(status_code=404, detail="Played song not found")
    
    # Delete from database
    await db.delete(played_song)
    await db.commit()
    
    return {"ok": True, "message": "Played song deleted successfully"}

@app.post("/api/played-songs/clear")
async def clear_played_songs(
    current_user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    """Clear all played songs for the user"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database not available")
    
    # Delete all played songs for the user
    await db.execute(
        delete(PlayedSongs).where(PlayedSongs.user_id == current_user['id'])
    )
    await db.commit()
    
    return {"ok": True, "message": "All played songs cleared successfully"}

@app.get("/api/qr/{username}")
async def generate_qr(username: str):
    qr = qrcode.QRCode(
        version=1,
        error_correction=qrcode.constants.ERROR_CORRECT_H,
        box_size=10,
        border=4,
    )
    qr.add_data(f"{BASE_URL}/{username}")
    qr.make(fit=True)
    
    img = qr.make_image(fill_color="black", back_color="white")
    
    # Create a buffer to hold the image data in memory
    buffer = BytesIO()
    img.save(buffer, format="PNG")
    
    # Get the byte value of the image from the buffer
    img_bytes = buffer.getvalue()
    
    # Return the image bytes with the correct "image/png" media type
    return Response(content=img_bytes, media_type="image/png")

@app.post("/api/users/{user_id}/follow")
async def follow_user(
    user_id: str,
    current_user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        if user_id == current_user["id"]:
            raise HTTPException(status_code=400, detail="Cannot follow yourself")
        
        target_result = await db.execute(
            select(User).where(User.id == user_id)
        )
        target = target_result.scalar_one_or_none()
        if not target:
            raise HTTPException(status_code=404, detail="User not found")
        
        existing = await db.execute(
            select(UserFollow).where(
                and_(
                    UserFollow.follower_id == current_user["id"],
                    UserFollow.following_id == user_id
                )
            )
        )
        if existing.scalar_one_or_none():
            raise HTTPException(status_code=400, detail="Already following")
        
        follow = UserFollow(
            follower_id=current_user["id"],
            following_id=user_id
        )
        db.add(follow)
        await db.commit()
        
        await create_notification(
            user_id=user_id,
            title="New Follower!",
            message=f"{current_user['display_name']} is now following you",
            notification_type="social",
            icon="fas fa-user-plus",
            db=db
        )
        
        await update_analytics(
            user_id,
            "follower",
            value=1,
            db=db
        )
        
        return {"ok": True, "message": "Followed successfully"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.delete("/api/users/{user_id}/follow")
async def unfollow_user(
    user_id: str,
    current_user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(UserFollow).where(
                and_(
                    UserFollow.follower_id == current_user["id"],
                    UserFollow.following_id == user_id
                )
            )
        )
        follow = result.scalar_one_or_none()
        if not follow:
            raise HTTPException(status_code=404, detail="Not following")
        
        await db.delete(follow)
        await db.commit()
        
        await update_analytics(
            user_id,
            "follower",
            value=-1,
            db=db
        )
        
        return {"ok": True, "message": "Unfollowed successfully"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/playlists")
async def create_playlist(
    playlist_data: PlaylistCreate,
    user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        playlist = Playlist(
            user_id=user["id"],
            name=playlist_data.name,
            description=playlist_data.description,
            is_public=playlist_data.is_public
        )
        db.add(playlist)
        await db.commit()
        await db.refresh(playlist)
        
        return {
            "ok": True,
            "playlist": {
                "id": str(playlist.id),
                "name": playlist.name,
                "description": playlist.description,
                "is_public": playlist.is_public,
                "track_count": 0
            }
        }
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/playlists/{playlist_id}/tracks")
async def add_track_to_playlist(
    playlist_id: str,
    track_data: PlaylistTrackAdd,
    user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(Playlist).where(
                and_(
                    Playlist.id == playlist_id,
                    Playlist.user_id == user["id"]
                )
            )
        )
        playlist = result.scalar_one_or_none()
        if not playlist:
            raise HTTPException(status_code=404, detail="Playlist not found")
        
        track = {
            "id": track_data.track_id,
            "name": track_data.track_name,
            "artist": track_data.artist_name,
            "duration_ms": track_data.duration_ms,
            "platform": track_data.platform,
            "url": track_data.platform_url,
            "added_at": datetime.utcnow().isoformat()
        }
        
        if not playlist.tracks:
            playlist.tracks = []
        playlist.tracks.append(track)
        playlist.updated_at = datetime.utcnow()
        
        await db.commit()
        
        return {"ok": True, "message": "Track added to playlist"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/withdraw")
async def request_withdrawal(
    request: Request,
    withdrawal_data: WithdrawalRequest,
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db)
):
    """
    Process withdrawal request for streamers.
    
    Enhanced with comprehensive error handling and logging to fix 400 Bad Request issues:
    - Added try-catch blocks for validation errors (422)
    - Improved authentication error messages (401/403)
    - Added request/response logging via middleware
    - Enhanced frontend error handling with credentials: 'include'
    """
    try:
        logger.info(f"Withdrawal request from user {user['id']}: ${withdrawal_data.amount_cents/100:.2f} via {withdrawal_data.platform}")
        
        if not DB_AVAILABLE or not db:
            logger.error("Database unavailable for withdrawal request")
            raise HTTPException(status_code=503, detail="Database unavailable")
        
        # Get user object with current balance
        result = await db.execute(
            select(User).where(User.id == user["id"])
        )
        user_obj = result.scalar_one_or_none()
        if not user_obj:
            logger.error(f"User {user['id']} not found in database")
            raise HTTPException(status_code=404, detail="User not found")
        
        logger.info(f"User {user['id']} current balance: ${user_obj.balance_cents/100:.2f}")
        
        # Check if sufficient balance
        if withdrawal_data.amount_cents > user_obj.balance_cents:
            logger.warning(f"Insufficient balance for user {user['id']}: requested ${withdrawal_data.amount_cents/100:.2f}, available ${user_obj.balance_cents/100:.2f}")
            raise HTTPException(
                status_code=400,
                detail=f"Insufficient balance. Available: ${user_obj.balance_cents / 100:.2f}"
            )
        
        # Check for existing pending withdrawal
        active_withdrawal = await db.execute(
            select(Withdrawal).where(
                and_(
                    Withdrawal.user_id == user["id"],
                    Withdrawal.status == "pending"
                )
            )
        )
        if active_withdrawal.scalar_one_or_none():
            logger.warning(f"User {user['id']} already has a pending withdrawal")
            raise HTTPException(
                status_code=400,
                detail="You already have a pending withdrawal"
            )
        
        # Create withdrawal record
        withdrawal = Withdrawal(
            user_id=user["id"],
            amount_cents=withdrawal_data.amount_cents,
            platform=withdrawal_data.platform,
            platform_identifier=withdrawal_data.platform_identifier,
            status="pending"
        )
        db.add(withdrawal)
        
        # Update user balance
        user_obj.balance_cents -= withdrawal_data.amount_cents
        
        # Create transaction log
        transaction = TransactionLog(
            user_id=user["id"],
            transaction_type="withdrawal_request",
            amount_cents=-withdrawal_data.amount_cents,
            balance_after_cents=user_obj.balance_cents,
            description=f"Withdrawal request via {withdrawal_data.platform}",
            withdrawal_id=withdrawal.id
        )
        db.add(transaction)
        
        await db.commit()
        
        logger.info(f"Withdrawal request created successfully for user {user['id']}: {withdrawal.id}")
        
        # Create notification
        await create_notification(
            user_id=user["id"],
            title="Withdrawal Requested",
            message=f"Your withdrawal of ${withdrawal_data.amount_cents / 100:.2f} has been submitted",
            notification_type="financial",
            icon="fas fa-money-check-alt",
            db=db
        )
        
        return {
            "ok": True,
            "message": "Withdrawal requested successfully",
            "withdrawal_id": str(withdrawal.id)
        }
        
    except HTTPException:
        # Re-raise HTTP exceptions as-is
        raise
    except ValidationError as e:
        logger.error(f"Validation error in withdrawal request: {e}")
        # Extract validation error details
        error_details = []
        for error in e.errors():
            field = error.get('loc', ['unknown'])[-1] if error.get('loc') else 'unknown'
            msg = error.get('msg', 'Invalid value')
            error_details.append(f"{field}: {msg}")
        
        raise HTTPException(
            status_code=422,
            detail=f"Validation error: {'; '.join(error_details)}"
        )
    except Exception as e:
        logger.error(f"Unexpected error in withdrawal request for user {user.get('id', 'unknown')}: {str(e)}")
        await db.rollback() if db else None
        raise HTTPException(
            status_code=500,
            detail="An unexpected error occurred while processing your withdrawal request"
        )

@app.get("/api/withdrawals")
async def get_withdrawals(
    user: Dict = Depends(require_streamer),
    db: AsyncSession = Depends(get_db),
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(Withdrawal).where(Withdrawal.user_id == user["id"])
            .order_by(Withdrawal.requested_at.desc())
            .limit(limit)
            .offset(offset)
        )
        withdrawals = result.scalars().all()
        
        return {
            "ok": True,
            "withdrawals": [{
                "id": str(w.id),
                "amount": w.amount_cents / 100,
                "platform": w.platform,
                "status": w.status,
                "requested_at": w.requested_at.isoformat(),
                "processed_at": w.processed_at.isoformat() if w.processed_at else None,
                "admin_notes": w.admin_notes
            } for w in withdrawals]
        }
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.get("/api/notifications")
async def get_notifications(
    user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db),
    unread_only: bool = Query(False)
):
    if DB_AVAILABLE and db:
        query = select(Notification).where(Notification.user_id == user["id"])
        if unread_only:
            query = query.where(Notification.is_read == False)
        query = query.order_by(Notification.created_at.desc()).limit(50)
        
        result = await db.execute(query)
        notifications = result.scalars().all()
        
        return {
            "ok": True,
            "notifications": [{
                "id": str(n.id),
                "title": n.title,
                "message": n.message,
                "type": n.notification_type,
                "icon": n.icon,
                "action_url": n.action_url,
                "is_read": n.is_read,
                "created_at": n.created_at.isoformat()
            } for n in notifications]
        }
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/notifications/{notification_id}/read")
async def mark_notification_read(
    notification_id: str,
    user: Dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(Notification).where(
                and_(
                    Notification.id == notification_id,
                    Notification.user_id == user["id"]
                )
            )
        )
        notification = result.scalar_one_or_none()
        if not notification:
            raise HTTPException(status_code=404, detail="Notification not found")
        
        notification.is_read = True
        notification.read_at = datetime.utcnow()
        await db.commit()
        
        return {"ok": True}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

async def sync_user_balance_from_analytics(user_id: str, db: AsyncSession) -> dict:
    """Sync user balance from analytics data to fix inconsistencies"""
    try:
        # Ensure user_id is properly formatted as UUID
        try:
            if isinstance(user_id, str):
                user_uuid = uuid.UUID(user_id)
                user_id_str = str(user_uuid)
            else:
                user_id_str = str(user_id)
        except ValueError:
            logger.error(f"Invalid UUID format: {user_id}")
            return {"error": "Invalid user ID format"}
        
        # Get all analytics for this user
        logger.info(f"Syncing balance for user ID: {user_id_str}")
        
        result = await db.execute(
            select(func.sum(StreamerAnalytics.revenue_cents)).where(
                StreamerAnalytics.user_id == user_id_str
            )
        )
        total_revenue_analytics = result.scalar() or 0
        logger.info(f"  - Total revenue from analytics: ${total_revenue_analytics / 100:.2f}")
        
        # FALLBACK: Calculate from Payment records if analytics are empty
        if total_revenue_analytics == 0:
            logger.info("  - Analytics empty, calculating from Payment records...")
            
            # Get all completed payments for requests belonging to this streamer
            payment_result = await db.execute(
                select(func.sum(Payment.amount_cents)).select_from(Payment).join(
                    SongRequest, Payment.request_id == SongRequest.id
                ).where(
                    and_(
                        SongRequest.streamer_id == user_id_str,
                        Payment.status == "completed"
                    )
                )
            )
            total_gross_payments = payment_result.scalar() or 0
            
            # Get user to check referral bonus
            user_result = await db.execute(
                select(User).where(User.id == user_id_str)
            )
            user = user_result.scalar_one_or_none()
            
            if user:
                # Calculate earnings (70% + referral bonus)
                referral_bonus_percent = user.referral_bonus_percent or 0
                earnings_rate = 0.7 + (referral_bonus_percent / 100.0)
                total_revenue = int(total_gross_payments * earnings_rate)
                logger.info(f"  - Total gross payments: ${total_gross_payments / 100:.2f}")
                logger.info(f"  - Earnings rate: {earnings_rate * 100:.1f}%")
                logger.info(f"  - Calculated earnings: ${total_revenue / 100:.2f}")
            else:
                return {"error": "User not found"}
        else:
            total_revenue = total_revenue_analytics
            # Still need to get the user
            user_result = await db.execute(
                select(User).where(User.id == user_id_str)
            )
            user = user_result.scalar_one_or_none()
            
            if not user:
                return {"error": "User not found"}
        
        # Calculate total withdrawals
        withdrawal_result = await db.execute(
            select(func.sum(Withdrawal.amount_cents)).where(
                and_(
                    Withdrawal.user_id == user_id_str,
                    Withdrawal.status.in_(["completed", "processing"])
                )
            )
        )
        total_withdrawals = withdrawal_result.scalar() or 0
        
        # Also check TransactionLog for more accurate balance
        transaction_result = await db.execute(
            select(func.sum(TransactionLog.amount_cents)).where(
                and_(
                    TransactionLog.user_id == user_id_str,
                    TransactionLog.transaction_type == "earning"
                )
            )
        )
        total_transaction_earnings = transaction_result.scalar() or 0
        
        # Use the higher value between analytics and transaction logs
        if total_transaction_earnings > total_revenue:
            logger.info(f"  - Using transaction log total: ${total_transaction_earnings / 100:.2f} (higher than analytics)")
            total_revenue = total_transaction_earnings
        
        # Update user balances
        old_balance = user.balance_cents or 0
        old_total_earned = user.total_earned_cents or 0
        
        user.total_earned_cents = total_revenue
        user.balance_cents = total_revenue - total_withdrawals
        
        logger.info(f"Syncing balance for user {user.username} (ID: {user_id_str})")
        logger.info(f"  - Total revenue: ${total_revenue / 100:.2f}")
        logger.info(f"  - Total withdrawals: ${total_withdrawals / 100:.2f}")
        logger.info(f"  - Old balance: ${old_balance / 100:.2f} -> New balance: ${user.balance_cents / 100:.2f}")
        logger.info(f"  - Old total earned: ${old_total_earned / 100:.2f} -> New total earned: ${user.total_earned_cents / 100:.2f}")
        
        await db.commit()
        
        return {
            "success": True,
            "old_balance_cents": old_balance,
            "new_balance_cents": user.balance_cents,
            "old_total_earned_cents": old_total_earned,
            "new_total_earned_cents": user.total_earned_cents,
            "total_revenue_cents": total_revenue,
            "total_withdrawals_cents": total_withdrawals,
            "calculation_method": "payments" if total_revenue_analytics == 0 else "analytics"
        }
    except Exception as e:
        logger.error(f"Error syncing balance for user {user_id}: {e}")
        await db.rollback()
        return {"error": str(e)}

async def fix_historical_analytics_revenue(user_id: str, db: AsyncSession) -> dict:
    """Fix historical analytics by recalculating revenue_cents to use earnings (70%) instead of gross"""
    try:
        # Get the user to check referral bonus
        user_result = await db.execute(
            select(User).where(User.id == user_id)
        )
        user = user_result.scalar_one_or_none()
        
        if not user:
            return {"error": "User not found"}
        
        # Calculate earnings rate (70% + referral bonus)
        referral_bonus_percent = user.referral_bonus_percent or 0
        earnings_rate = 0.7 + (referral_bonus_percent / 100.0)
        
        # Get all analytics records that might have gross amounts
        analytics_result = await db.execute(
            select(StreamerAnalytics).where(
                StreamerAnalytics.user_id == user_id
            )
        )
        analytics_records = analytics_result.scalars().all()
        
        total_corrected = 0
        records_updated = 0
        
        for record in analytics_records:
            if record.revenue_cents and record.revenue_cents > 0:
                # Check if this looks like a gross amount (if it's divisible by 100 and seems too high)
                # Assume amounts > $50 per hour are likely gross amounts that need correction
                if record.revenue_cents > 5000:  # $50
                    old_revenue = record.revenue_cents
                    # Recalculate as earnings
                    new_revenue = int(old_revenue * earnings_rate)
                    record.revenue_cents = new_revenue
                    
                    difference = old_revenue - new_revenue
                    total_corrected += difference
                    records_updated += 1
                    
                    logger.info(f"  - Fixed analytics record {record.date} hour {record.hour}: ${old_revenue/100:.2f} -> ${new_revenue/100:.2f}")
        
        await db.commit()
        
        logger.info(f"Fixed {records_updated} analytics records for user {user.username}")
        logger.info(f"Total amount corrected: ${total_corrected / 100:.2f}")
        
        return {
            "success": True,
            "records_updated": records_updated,
            "total_corrected_cents": total_corrected,
            "earnings_rate": earnings_rate
        }
    except Exception as e:
        logger.error(f"Error fixing analytics for user {user_id}: {e}")
        await db.rollback()
        return {"error": str(e)}

@app.post("/api/admin/fix-analytics/{user_id}")
async def admin_fix_analytics(
    user_id: str,
    is_admin: bool = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db)
):
    """Admin endpoint to fix historical analytics data"""
    if not is_admin:
        raise HTTPException(status_code=403, detail="Admin access required")
    
    if not DB_AVAILABLE:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    result = await fix_historical_analytics_revenue(user_id, db)
    
    if "error" in result:
        raise HTTPException(status_code=400, detail=result["error"])
    
    # After fixing analytics, sync the balance
    sync_result = await sync_user_balance_from_analytics(user_id, db)
    
    return {
        "analytics_fix": result,
        "balance_sync": sync_result
    }

@app.post("/api/admin/sync-balance/{user_id}")
async def admin_sync_user_balance(
    user_id: str,
    is_admin: bool = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db)
):
    """Admin endpoint to sync a user's balance from analytics"""
    if not is_admin:
        raise HTTPException(status_code=403, detail="Admin access required")
    
    if not DB_AVAILABLE:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    result = await sync_user_balance_from_analytics(user_id, db)
    
    if "error" in result:
        raise HTTPException(status_code=400, detail=result["error"])
    
    return result

@app.post("/api/admin/sync-all-balances")
async def admin_sync_all_balances(
    is_admin: bool = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db)
):
    """Admin endpoint to sync balances for all streamers"""
    if not is_admin:
        raise HTTPException(status_code=403, detail="Admin access required")
    
    if not DB_AVAILABLE:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    # Get all streamers
    result = await db.execute(
        select(User).where(User.role == "streamer")
    )
    streamers = result.scalars().all()
    
    synced_count = 0
    total_revenue = 0
    errors = []
    
    for streamer in streamers:
        try:
            sync_result = await sync_user_balance_from_analytics(str(streamer.id), db)
            if sync_result.get("success"):
                synced_count += 1
                total_revenue += sync_result["new_total_earned_cents"]
            else:
                errors.append(f"{streamer.username}: {sync_result.get('error', 'Unknown error')}")
        except Exception as e:
            errors.append(f"{streamer.username}: {str(e)}")
    
    return {
        "success": True,
        "streamers_synced": synced_count,
        "total_streamers": len(streamers),
        "total_revenue_cents": total_revenue,
        "errors": errors
    }

@app.get("/api/admin/streamers-data")
async def get_streamers_data(
    is_admin: bool = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db)
):
    """Admin endpoint to get detailed streamers data"""
    if not is_admin:
        raise HTTPException(status_code=403, detail="Admin access required")
    
    if not DB_AVAILABLE:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    # Get streamers with additional data
    result = await db.execute(
        select(User).where(User.role == "streamer").order_by(User.total_earned_cents.desc())
    )
    streamers = result.scalars().all()
    
    streamers_data = []
    
    for streamer in streamers:
        # Get follower count
        follower_count = await db.scalar(
            select(func.count(UserFollow.id)).where(UserFollow.following_id == streamer.id)
        ) or 0
        
        # Get request count
        request_count = await db.scalar(
            select(func.count(SongRequest.id)).where(SongRequest.streamer_id == streamer.id)
        ) or 0
        
        streamers_data.append({
            "id": str(streamer.id),
            "username": streamer.username,
            "display_name": streamer.display_name,
            "avatar_url": streamer.avatar_url,
            "total_earned_cents": streamer.total_earned_cents or 0,
            "balance_cents": streamer.balance_cents or 0,
            "lifetime_requests_received": request_count,
            "follower_count": follower_count,
            "is_verified": streamer.is_verified,
            "is_partner": streamer.is_partner,
            "is_live": streamer.is_live,
            "last_seen": streamer.last_seen.isoformat() if streamer.last_seen else None,
            "created_at": streamer.created_at.isoformat() if streamer.created_at else None
        })
    
    return {
        "streamers": streamers_data,
        "total_count": len(streamers_data)
    }

@app.get("/api/admin/users-data")
async def get_users_data(
    is_admin: bool = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db),
    role: str = None,
    status: str = None,
    search: str = None
):
    """Admin endpoint to get detailed users data with filtering"""
    if not is_admin:
        raise HTTPException(status_code=403, detail="Admin access required")
    
    if not DB_AVAILABLE:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    # Build query with filters
    query = select(User).order_by(User.created_at.desc())
    
    if role and role != "all":
        query = query.where(User.role == role)
    
    if search:
        search_pattern = f"%{search}%"
        query = query.where(
            or_(
                User.username.ilike(search_pattern),
                User.email.ilike(search_pattern),
                User.display_name.ilike(search_pattern)
            )
        )
    
    result = await db.execute(query)
    users = result.scalars().all()
    
    users_data = []
    
    for user in users:
        # Get additional user stats
        song_requests_count = 0
        last_activity = None
        
        try:
            # Get song request count
            requests_result = await db.execute(
                select(func.count(SongRequest.id)).where(SongRequest.requester_id == user.id)
            )
            song_requests_count = requests_result.scalar() or 0
            
            # Get last activity (could be last request, last login, etc.)
            # For now, we'll use created_at as a placeholder
            last_activity = user.created_at
            
        except Exception as e:
            print(f"Error getting stats for user {user.username}: {e}")
        
        users_data.append({
            "id": str(user.id),
            "username": user.username,
            "display_name": user.display_name,
            "email": user.email or "Not provided",
            "role": user.role,
            "avatar_url": user.avatar_url or "/static/default-avatar.png",
            "total_earned": (user.total_earned_cents or 0) / 100,
            "balance": (user.balance_cents or 0) / 100,
            "song_requests": song_requests_count,
            "created_at": user.created_at.strftime("%Y-%m-%d %H:%M") if user.created_at else "Unknown",
            "last_activity": last_activity.strftime("%Y-%m-%d %H:%M") if last_activity else "Unknown",
            "status": "Active" if user.role else "Inactive"
        })
    
    return {
        "users": users_data,
        "total_count": len(users_data)
    }

@app.get("/api/admin/financial-data")
async def get_financial_data(
    is_admin: bool = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db)
):
    """Admin endpoint to get financial analytics data"""
    if not is_admin:
        raise HTTPException(status_code=403, detail="Admin access required")
    
    if not DB_AVAILABLE:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    try:
        # Get total revenue (gross payments)
        total_revenue_result = await db.execute(
            select(func.sum(Payment.amount_cents)).where(Payment.status == "succeeded")
        )
        total_revenue_cents = total_revenue_result.scalar() or 0
        
        # Get total transactions count
        total_transactions_result = await db.execute(
            select(func.count(Payment.id)).where(Payment.status == "succeeded")
        )
        total_transactions = total_transactions_result.scalar() or 0
        
        # Calculate platform fees (30% of total revenue)
        platform_fees_cents = int(total_revenue_cents * 0.3)
        
        # Get pending payouts (total balances)
        pending_payouts_result = await db.execute(
            select(func.sum(User.balance_cents)).where(User.role == "streamer")
        )
        pending_payouts_cents = pending_payouts_result.scalar() or 0
        
        # Get recent transactions (last 20)
        recent_transactions_result = await db.execute(
            select(Payment)
            .where(Payment.status == "succeeded")
            .order_by(Payment.created_at.desc())
            .limit(20)
        )
        recent_payments = recent_transactions_result.scalars().all()
        
        transactions_data = []
        for payment in recent_payments:
            # Get the streamer info
            streamer_result = await db.execute(
                select(User).where(User.id == payment.streamer_id)
            )
            streamer = streamer_result.scalar_one_or_none()
            
            gross_amount = payment.amount_cents
            fee_amount = int(gross_amount * 0.3)
            net_amount = gross_amount - fee_amount
            
            transactions_data.append({
                "id": str(payment.id),
                "streamer_name": streamer.display_name if streamer else "Unknown",
                "streamer_username": streamer.username if streamer else "unknown",
                "gross_amount": gross_amount / 100,
                "fee_amount": fee_amount / 100,
                "net_amount": net_amount / 100,
                "created_at": payment.created_at.strftime("%Y-%m-%d %H:%M") if payment.created_at else "Unknown",
                "status": payment.status
            })
        
        return {
            "total_revenue_cents": total_revenue_cents,
            "total_transactions": total_transactions,
            "platform_fees_cents": platform_fees_cents,
            "pending_payouts_cents": pending_payouts_cents,
            "recent_transactions": transactions_data
        }
        
    except Exception as e:
        print(f"Error getting financial data: {e}")
        return {
            "total_revenue_cents": 0,
            "total_transactions": 0,
            "platform_fees_cents": 0,
            "pending_payouts_cents": 0,
            "recent_transactions": []
        }

@app.post("/api/user/sync-balance")
async def user_sync_balance(
    user: dict = Depends(require_user),
    db: AsyncSession = Depends(get_db)
):
    """User endpoint to sync their own balance from analytics (rate limited)"""
    if not DB_AVAILABLE:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    # Rate limit: 1 sync per hour per user
    allowed, remaining = await rate_limiter.check_rate_limit(
        f"sync_balance:{user['id']}", 
        1, 
        3600
    )
    
    if not allowed:
        raise HTTPException(
            status_code=429, 
            detail="Balance sync rate limit exceeded. Please try again in an hour."
        )
    
    result = await sync_user_balance_from_analytics(user['id'], db)
    
    if "error" in result:
        raise HTTPException(status_code=400, detail=result["error"])
    
    return result

@app.post("/api/admin/test-payment/{request_id}")
async def test_payment_webhook(
    request_id: str,
    amount_cents: int = 1000,
    is_admin: bool = Depends(get_admin_user),
    db: AsyncSession = Depends(get_db)
):
    """Admin endpoint to test payment processing"""
    if not is_admin:
        raise HTTPException(status_code=403, detail="Admin access required")
    
    if not DB_AVAILABLE:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    # Get the request
    result = await db.execute(
        select(SongRequest).where(SongRequest.id == request_id)
    )
    song_request = result.scalar_one_or_none()
    
    if not song_request:
        raise HTTPException(status_code=404, detail="Request not found")
    
    # Simulate a Stripe webhook event
    fake_event = {
        'type': 'checkout.session.completed',
        'data': {
            'object': {
                'id': f'cs_test_{request_id}',
                'amount_total': amount_cents,
                'metadata': {
                    'request_id': str(song_request.id),
                    'streamer_id': str(song_request.streamer_id),
                    'type': 'tip'
                },
                'payment_intent': f'pi_test_{request_id}'
            }
        }
    }
    
    # Process the payment through the same logic as the webhook
    session = fake_event['data']['object']
    
    # Create a payment record
    payment = Payment(
        request_id=song_request.id,
        amount_cents=amount_cents,
        type="tip",
        status="completed",
        stripe_session_id=session['id'],
        stripe_payment_intent=session['payment_intent'],
        completed_at=datetime.utcnow()
    )
    db.add(payment)
    
    # Update the request
    song_request.is_paid = True
    song_request.total_amount_cents = amount_cents
    song_request.priority_score = calculate_priority(
        True,
        song_request.total_amount_cents,
        song_request.created_at,
        song_request.submitter_type,
        song_request.vote_score
    )
    
    # Get the streamer
    streamer_result = await db.execute(
        select(User).where(User.id == song_request.streamer_id)
    )
    streamer = streamer_result.scalar_one_or_none()
    
    if streamer:
        earnings = int(amount_cents * (0.7 + (streamer.referral_bonus_percent / 100.0)))
        
        # Update balances
        old_balance = streamer.balance_cents or 0
        old_total = streamer.total_earned_cents or 0
        
        streamer.balance_cents = (streamer.balance_cents or 0) + earnings
        streamer.total_earned_cents = (streamer.total_earned_cents or 0) + earnings
        streamer.lifetime_tips_received = (streamer.lifetime_tips_received or 0) + amount_cents
        
        # Create transaction log
        transaction = TransactionLog(
            user_id=streamer.id,
            transaction_type="earning",
            amount_cents=earnings,
            balance_after_cents=streamer.balance_cents,
            description=f"Test tip for: {song_request.track_name}",
            request_id=song_request.id
        )
        db.add(transaction)
        
        # Update analytics
        await update_analytics(
            str(streamer.id),
            "request",
            metadata={
                "is_paid": True,
                "amount": earnings
            },
            db=db
        )
        
        await db.commit()
        
        return {
            "success": True,
            "request_id": str(request_id),
            "amount_cents": amount_cents,
            "earnings_cents": earnings,
            "old_balance_cents": old_balance,
            "new_balance_cents": streamer.balance_cents,
            "old_total_earned_cents": old_total,
            "new_total_earned_cents": streamer.total_earned_cents
        }
    
    raise HTTPException(status_code=404, detail="Streamer not found")

@app.post("/api/payments/verify/{request_id}")
async def verify_payment(
    request_id: str,
    db: AsyncSession = Depends(get_db)
):
    """Verify payment status for a request - fallback for when webhooks fail"""
    if not DB_AVAILABLE or not db:
        raise HTTPException(status_code=503, detail="Database unavailable")
    
    # Get the request
    result = await db.execute(
        select(SongRequest).where(SongRequest.id == request_id)
    )
    song_request = result.scalar_one_or_none()
    
    if not song_request:
        raise HTTPException(status_code=404, detail="Request not found")
    
    # Check if already processed
    if song_request.status != "pending_payment":
        return {
            "ok": True,
            "status": song_request.status,
            "is_paid": song_request.is_paid,
            "message": "Request already processed"
        }
    
    # Get the payment record
    payment_result = await db.execute(
        select(Payment).where(
            and_(
                Payment.request_id == request_id,
                Payment.type == "initial"
            )
        )
    )
    payment = payment_result.scalar_one_or_none()
    
    if not payment or not payment.stripe_session_id:
        raise HTTPException(status_code=404, detail="Payment record not found")
    
    try:
        # Check with Stripe
        session = stripe.checkout.Session.retrieve(payment.stripe_session_id)
        
        if session.payment_status == "paid":
            # Payment confirmed! Update everything
            payment.status = "completed"
            payment.completed_at = datetime.utcnow()
            payment.stripe_payment_intent = session.payment_intent
            
            # Update request
            song_request.is_paid = True
            song_request.total_amount_cents = session.amount_total
            song_request.status = "pending"
            
            # Calculate priority with payment
            song_request.priority_score = calculate_priority(
                True,
                song_request.total_amount_cents,
                song_request.created_at,
                song_request.submitter_type,
                song_request.vote_score
            )
            
            # Add to queue
            await queue_manager.add_request(
                str(song_request.streamer_id),
                str(song_request.id),
                song_request.priority_score
            )
            
            # Update analytics
            await update_analytics(
                str(song_request.streamer_id),
                "request",
                metadata={"is_paid": True, "amount": session.amount_total},
                db=db
            )
            
            # Notify streamer via websocket
            await broadcast_to_streamer(str(song_request.streamer_id), {
                "type": "new_request",
                "request": {
                    "id": str(song_request.id),
                    "track_name": song_request.track_name,
                    "artist_name": song_request.artist_name,
                    "submitter_display": song_request.submitter_display,
                    "is_paid": True,
                    "amount_cents": session.amount_total,
                    "note": song_request.note
                }
            })
            
            # Update streamer balance
            streamer_result = await db.execute(
                select(User).where(User.id == song_request.streamer_id)
            )
            streamer = streamer_result.scalar_one_or_none()
            
            if streamer:
                earnings = int(session.amount_total * (0.7 + (streamer.referral_bonus_percent / 100.0)))
                platform_fee = session.amount_total - earnings
                
                streamer.balance_cents = (streamer.balance_cents or 0) + earnings
                streamer.total_earned_cents = (streamer.total_earned_cents or 0) + earnings
                streamer.lifetime_tips_received = (streamer.lifetime_tips_received or 0) + session.amount_total
                
                # Create transaction log
                earnings_transaction = TransactionLog(
                    user_id=streamer.id,
                    transaction_type="earning",
                    amount_cents=earnings,
                    balance_after_cents=streamer.balance_cents,
                    description=f"Tip for: {song_request.track_name}",
                    meta_data={
                        "gross_amount": session.amount_total,
                        "platform_fee": platform_fee,
                        "referral_bonus": streamer.referral_bonus_percent
                    },
                    request_id=song_request.id
                )
                db.add(earnings_transaction)
                
                # Create notification
                await create_notification(
                    user_id=str(streamer.id),
                    title="New Tip Received!",
                    message=f"${session.amount_total / 100:.2f} from {song_request.submitter_display}",
                    notification_type="financial",
                    action_url=f"/requests/{request_id}",
                    icon="fas fa-dollar-sign",
                    db=db
                )
            
            await db.commit()
            
            return {
                "ok": True,
                "status": "verified",
                "is_paid": True,
                "amount_cents": session.amount_total,
                "message": "Payment verified and request added to queue"
            }
        else:
            return {
                "ok": False,
                "status": "pending",
                "is_paid": False,
                "message": f"Payment status: {session.payment_status}"
            }
            
    except stripe.error.StripeError as e:
        logger.error(f"Stripe error verifying payment: {e}")
        raise HTTPException(status_code=500, detail="Failed to verify payment with Stripe")

@app.post("/api/stripe/webhook", include_in_schema=False)
async def stripe_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    payload = await request.body()
    sig_header = request.headers.get('stripe-signature')
    
    try:
        event = stripe.Webhook.construct_event(
            payload, sig_header, STRIPE_WEBHOOK_SECRET
        )
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid payload")
    except stripe.error.SignatureVerificationError:
        raise HTTPException(status_code=400, detail="Invalid signature")
    
    if event['type'] == 'checkout.session.completed':
        session = event['data']['object']
        request_id = session['metadata']['request_id']
        streamer_id = session['metadata']['streamer_id']
        
        if DB_AVAILABLE and db:
            payment_result = await db.execute(
                select(Payment).where(Payment.stripe_session_id == session['id'])
            )
            payment = payment_result.scalar_one_or_none()
            if payment:
                payment.status = "completed"
                payment.completed_at = datetime.utcnow()
                payment.stripe_payment_intent = session.get('payment_intent')
            
            request_result = await db.execute(
                select(SongRequest).where(SongRequest.id == request_id)
            )
            song_request = request_result.scalar_one_or_none()
            
            if song_request:
                if session['metadata']['type'] == 'bump':
                    # For bumps, just add to the amount
                    bump_amount = session['amount_total']
                    song_request.total_amount_cents += bump_amount
                    
                    # Recalculate priority with new amount
                    song_request.priority_score = calculate_priority(
                        True,
                        song_request.total_amount_cents,
                        song_request.created_at,
                        song_request.submitter_type,
                        song_request.vote_score
                    )
                    
                    # Update priority in queue
                    await queue_manager.update_priority(
                        str(song_request.streamer_id),
                        str(song_request.id),
                        song_request.priority_score
                    )
                else:
                    # Initial payment - mark as paid and add to queue
                    song_request.is_paid = True
                    song_request.total_amount_cents = session['amount_total']
                    song_request.status = "pending"  # Change from pending_payment to pending
                    
                    # Calculate priority with payment amount
                    song_request.priority_score = calculate_priority(
                        True,
                        song_request.total_amount_cents,
                        song_request.created_at,
                        song_request.submitter_type,
                        song_request.vote_score
                    )
                    
                    # Now add to queue after payment confirmed
                    await queue_manager.add_request(
                        str(song_request.streamer_id),
                        str(song_request.id),
                        song_request.priority_score
                    )
                    
                    # Update analytics with actual payment
                    await update_analytics(
                        str(song_request.streamer_id),
                        "request",
                        metadata={"is_paid": True, "amount": session['amount_total']},
                        db=db
                    )
                    
                    # Broadcast to streamer now that payment is confirmed
                    await broadcast_to_streamer(str(song_request.streamer_id), {
                        "type": "new_request",
                        "request": {
                            "id": str(song_request.id),
                            "track_name": song_request.track_name,
                            "artist_name": song_request.artist_name,
                            "submitter_display": song_request.submitter_display,
                            "is_paid": True,
                            "amount_cents": session['amount_total'],
                            "note": song_request.note
                        }
                    })
                
                streamer_result = await db.execute(
                    select(User).where(User.id == streamer_id)
                )
                streamer = streamer_result.scalar_one_or_none()
                
                if streamer:
                    earnings = int(session['amount_total'] * (0.7 + (streamer.referral_bonus_percent / 100.0)))
                    platform_fee = session['amount_total'] - earnings
                    
                    # Log the balance update for debugging
                    logger.info(f"Webhook: Updating balance for streamer {streamer.username} (ID: {streamer.id})")
                    logger.info(f"  - Gross amount: ${session['amount_total'] / 100:.2f}")
                    logger.info(f"  - Earnings: ${earnings / 100:.2f}")
                    logger.info(f"  - Balance before: ${(streamer.balance_cents or 0) / 100:.2f}")
                    logger.info(f"  - Total earned before: ${(streamer.total_earned_cents or 0) / 100:.2f}")
                    
                    # FIX: Safely handle None values when updating streamer's balance
                    streamer.balance_cents = (streamer.balance_cents or 0) + earnings
                    streamer.total_earned_cents = (streamer.total_earned_cents or 0) + earnings
                    streamer.lifetime_tips_received = (streamer.lifetime_tips_received or 0) + session['amount_total']
                    
                    logger.info(f"  - Balance after: ${streamer.balance_cents / 100:.2f}")
                    logger.info(f"  - Total earned after: ${streamer.total_earned_cents / 100:.2f}")
                    
                    earnings_transaction = TransactionLog(
                        user_id=streamer.id,
                        transaction_type="earning",
                        amount_cents=earnings,
                        balance_after_cents=streamer.balance_cents,
                        description=f"Tip for: {song_request.track_name}",
                        meta_data={
                            "gross_amount": session['amount_total'],
                            "platform_fee": platform_fee,
                            "referral_bonus": streamer.referral_bonus_percent
                        },
                        request_id=song_request.id
                    )
                    db.add(earnings_transaction)
                    
                    await create_notification(
                        user_id=str(streamer.id),
                        title="New Tip Received!",
                        message=f"${session['amount_total'] / 100:.2f} from {song_request.submitter_display}",
                        notification_type="financial",
                        action_url=f"/requests/{request_id}",
                        icon="fas fa-dollar-sign",
                        db=db
                    )
                    
                    # Update analytics BEFORE committing to ensure it's in the same transaction
                    await update_analytics(
                        str(streamer.id),
                        "request",
                        metadata={
                            "is_paid": True,
                            "amount": earnings  # Use earnings (after fees) not gross amount
                        },
                        db=db
                    )
                    
                    # Commit all changes together
                    await db.commit()
                    logger.info(f"  - Transaction committed successfully")
                    
                    # Update queue priority after transaction is committed
                    await queue_manager.update_priority(
                        str(streamer.id),
                        request_id,
                        song_request.priority_score
                    )
                    
                    # Broadcast updates after transaction is committed
                    await broadcast_to_streamer(str(streamer.id), {
                        "type": "new_tip",
                        "tip": {
                            "amount_cents": session['amount_total'],
                            "submitter_display": song_request.submitter_display,
                            "track_name": song_request.track_name
                        },
                        "new_balance_cents": streamer.balance_cents
                    })
    
    return {"ok": True}

@app.websocket("/ws/streamer/{streamer_id}")
async def websocket_streamer(
    websocket: WebSocket,
    streamer_id: str,
    db: AsyncSession = Depends(get_db)
):
    await websocket.accept()
    
    ws_key = f"streamer:{streamer_id}"
    if ws_key not in memory_cache["websockets"]:
        memory_cache["websockets"][ws_key] = set()
    memory_cache["websockets"][ws_key].add(websocket)
    
    try:
        queue_ids = await queue_manager.list_requests(streamer_id)
        queue_data = []
        
        if DB_AVAILABLE and db:
            for req_id in queue_ids[:50]:
                result = await db.execute(
                    select(SongRequest).where(SongRequest.id == req_id)
                )
                req = result.scalar_one_or_none()
                # Skip pending_payment requests
                if req and req.status == "pending":
                    eta = await calculate_queue_eta(
                        streamer_id,
                        req_id,
                        210,
                        db
                    )
                    queue_data.append({
                        "id": str(req.id),
                        "track_name": req.track_name,
                        "artist_name": req.artist_name,
                        "submitter_display": req.submitter_display,
                        "is_paid": req.is_paid,
                        "amount_cents": req.total_amount_cents,
                        "eta_seconds": eta,
                        "note": req.note
                    })
        
        await websocket.send_json({
            "type": "queue_update",
            "queue": queue_data
        })
        
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        memory_cache["websockets"][ws_key].discard(websocket)

@app.websocket("/ws/viewer/{username}")
async def websocket_viewer(
    websocket: WebSocket,
    username: str,
    db: AsyncSession = Depends(get_db)
):
    await websocket.accept()
    
    ws_key = f"viewer:{username}"
    if ws_key not in memory_cache["websockets"]:
        memory_cache["websockets"][ws_key] = set()
    memory_cache["websockets"][ws_key].add(websocket)
    
    try:
        if DB_AVAILABLE and db:
            result = await db.execute(
                select(User).where(
                    and_(User.username == username.lower(), User.role == "streamer")
                )
            )
            streamer = result.scalar_one_or_none()
            
            if streamer:
                queue_ids = await queue_manager.list_requests(str(streamer.id))
                queue_data = []
                
                for req_id in queue_ids[:20]:
                    req_result = await db.execute(
                        select(SongRequest).where(SongRequest.id == req_id)
                    )
                    req = req_result.scalar_one_or_none()
                    # Skip pending_payment requests
                    if req and req.status == "pending":
                        eta = await calculate_queue_eta(
                            str(streamer.id),
                            req_id,
                            210,
                            db
                        )
                        queue_data.append({
                            "id": str(req.id),
                            "track_name": req.track_name,
                            "artist_name": req.artist_name,
                            "submitter_display": req.submitter_display,
                            "is_paid": req.is_paid,
                            "amount_cents": req.total_amount_cents,
                            "eta_seconds": eta,
                            "thumbnail_url": req.thumbnail_url
                        })
                
                await websocket.send_json({
                    "type": "queue_update",
                    "queue": queue_data
                })
        
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        memory_cache["websockets"][ws_key].discard(websocket)

@app.get("/overlay/{username}", response_class=HTMLResponse)
async def overlay_page(
    username: str,
    theme: str = Query("modern", pattern="^(modern|classic|minimal|neon)$"),
    max_items: int = Query(10, ge=1, le=50),
    show_eta: bool = Query(True),
    transparent: bool = Query(True)
):
    # Theme styles remain for customization, with an added glow for paid items
    theme_styles = {
        "modern": {
            "bg": "rgba(15, 15, 15, 0.9)", "border": "1px solid rgba(139, 92, 246, 0.3)", "accent": "#8b5cf6",
            "text": "#ffffff", "secondary": "#9ca3af", "paid_glow": "0 0 12px rgba(234, 179, 8, 0.7)"
        },
        "classic": {
            "bg": "rgba(0, 0, 0, 0.8)", "border": "2px solid #ffffff", "accent": "#22c55e",
            "text": "#ffffff", "secondary": "#d1d5db", "paid_glow": "0 0 12px rgba(34, 197, 94, 0.7)"
        },
        "minimal": {
            "bg": "rgba(255, 255, 255, 0.95)", "border": "none", "accent": "#3b82f6",
            "text": "#1f2937", "secondary": "#6b7280", "paid_glow": "0 0 12px rgba(59, 130, 246, 0.7)"
        },
        "neon": {
            "bg": "rgba(0, 0, 0, 0.95)", "border": "2px solid #f97316", "accent": "#f97316",
            "text": "#ffffff", "secondary": "#fbbf24", "paid_glow": "0 0 15px #f97316"
        }
    }
    style = theme_styles.get(theme, theme_styles["modern"])
    
    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>streambeatz Fullscreen Overlay</title>
    <link rel="icon" type="image/x-icon" href="/favicon.ico">
    <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css">
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');
        
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        
        body {{
            font-family: 'Inter', sans-serif;
            background: {'transparent' if transparent else '#000000'};
            color: {style['text']};
            width: 100vw;
            height: 100vh;
            overflow: hidden;
            padding: 20px;
        }}

        .main-container {{
            display: flex;
            gap: 20px;
            width: 100%;
            height: 100%;
        }}

        .queue-column {{
            flex: 1;
            display: flex;
            flex-direction: column;
            background: {style['bg']};
            border: {style['border']};
            border-radius: 12px;
            padding: 16px;
            backdrop-filter: blur(10px);
            overflow: hidden;
        }}
        
        .column-header {{
            display: flex; align-items: center; justify-content: space-between;
            margin-bottom: 12px; padding-bottom: 12px;
            border-bottom: 1px solid rgba(255, 255, 255, 0.1);
            font-size: 18px; font-weight: 600;
        }}
        
        .column-title {{ display: flex; align-items: center; gap: 8px; }}

        .queue-count {{
            font-size: 12px; color: {style['secondary']};
            background: rgba(255, 255, 255, 0.1);
            padding: 2px 8px; border-radius: 12px;
        }}

        .queue-list {{
            flex-grow: 1; display: flex; flex-direction: column;
            gap: 8px; overflow-y: auto;
            position: relative;
        }}
        
        .queue-list::-webkit-scrollbar {{ width: 4px; }}
        .queue-list::-webkit-scrollbar-track {{ background: rgba(255, 255, 255, 0.05); border-radius: 2px; }}
        .queue-list::-webkit-scrollbar-thumb {{ background: {style['accent']}; border-radius: 2px; }}
        
        .queue-item {{
            background: rgba(255, 255, 255, 0.05); border-radius: 8px;
            padding: 10px; display: flex; align-items: center; gap: 10px;
            transition: opacity 0.3s ease, transform 0.3s ease;
            flex-shrink: 0;
        }}
        
        .queue-item.new-item {{
            animation: slideIn 0.4s ease-out;
        }}

        .paid-item {{
            border: 1px solid #eab308;
            box-shadow: {style['paid_glow']};
        }}
        
        @keyframes slideIn {{
            from {{ opacity: 0; transform: translateX(-20px); }}
            to {{ opacity: 1; transform: translateX(0); }}
        }}
        
        .queue-number {{
            min-width: 20px; height: 20px; background: {style['accent']};
            color: #000; border-radius: 4px; display: flex;
            align-items: center; justify-content: center;
            font-size: 11px; font-weight: 700;
        }}
        
        .queue-info {{ flex: 1; min-width: 0; }}
        
        .queue-track {{
            font-size: 14px; font-weight: 500;
            white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
        }}
        
        .queue-meta {{
            font-size: 12px; color: {style['secondary']}; margin-top: 2px;
            display: flex; align-items: center; gap: 6px; flex-wrap: wrap;
        }}
        
        .queue-submitter {{ max-width: 150px; }}
        
        .queue-eta, .queue-tip {{
            background: rgba(255, 255, 255, 0.1); padding: 2px 6px;
            border-radius: 4px; font-size: 10px;
        }}
        
        .queue-tip {{
            background: #eab308; color: #000; font-weight: 700;
        }}
        
        .empty-queue {{
            text-align: center; padding: 40px 20px;
            color: {style['secondary']}; margin: auto;
        }}
        
        .empty-icon {{ font-size: 48px; opacity: 0.3; margin-bottom: 12px; }}

        #now-playing-banner {{
            position: fixed; bottom: 20px; left: 50%;
            width: 90%; max-width: 800px;
            background: {style['bg']};
            border: 1px solid {style['accent']};
            box-shadow: 0 0 20px {style['accent']}80;
            padding: 12px 20px; border-radius: 12px;
            z-index: 100;
            display: flex; align-items: center; gap: 15px;
            transition: opacity 0.5s, transform 0.5s;
            opacity: 0; transform: translate(-50%, 20px); pointer-events: none;
        }}
        #now-playing-banner.visible {{
            opacity: 1;
            transform: translateX(-50%);
            pointer-events: all;
        }}
        .now-playing-label {{
            font-size: 14px; font-weight: 700; color: {style['accent']};
        }}
        .now-playing-details {{ font-size: 14px; }}
    </style>
</head>
<body>

    <div class="main-container">
        <!-- Free Requests Column -->
        <div class="queue-column">
            <div class="column-header">
                <div class="column-title"><i class="fas fa-music" style="color: {style['secondary']};"></i><span>Song Queue</span></div>
                <div id="freeQueueCount" class="queue-count">0 songs</div>
            </div>
            <div id="freeQueueList" class="queue-list">
                <div class="empty-queue"><div class="empty-icon">🎵</div><div>No free requests</div></div>
            </div>
        </div>

        <!-- Paid Requests Column -->
        <div class="queue-column">
            <div class="column-header">
                <div class="column-title"><i class="fas fa-rocket" style="color: #eab308;"></i><span>Priority Queue</span></div>
                <div id="paidQueueCount" class="queue-count">0 songs</div>
            </div>
            <div id="paidQueueList" class="queue-list">
                <div class="empty-queue"><div class="empty-icon">⭐</div><div>Tip to jump the queue!</div></div>
            </div>
        </div>
    </div>

    <!-- Now Playing Banner -->
    <div id="now-playing-banner">
        <span class="now-playing-label">Now Playing:</span>
        <span id="now-playing-details" class="now-playing-details"></span>
    </div>
    
    <!-- Mini Player Controls for Overlay -->
    <div id="overlay-mini-player" style="
        position: fixed; 
        bottom: 80px; 
        left: 50%; 
        transform: translateX(-50%);
        width: 90%; 
        max-width: 600px;
        background: {style['bg']};
        border: 1px solid {style['accent']};
        border-radius: 12px;
        padding: 12px 20px;
        z-index: 99;
        display: none;
        transition: opacity 0.3s ease;
    ">
        <div style="display: flex; align-items: center; gap: 15px;">
            <!-- Play/Pause Button -->
            <button id="overlay-play-btn" onclick="toggleOverlayPlayback()" style="
                background: {style['accent']};
                border: none;
                border-radius: 50%;
                width: 40px;
                height: 40px;
                display: flex;
                align-items: center;
                justify-content: center;
                cursor: pointer;
                transition: opacity 0.2s;
            ">
                <i class="fas fa-play" style="color: #000; font-size: 14px;"></i>
            </button>
            
            <!-- Song Info -->
            <div style="flex: 1; min-width: 0;">
                <div id="overlay-track-name" style="
                    font-size: 14px; 
                    font-weight: 600; 
                    white-space: nowrap; 
                    overflow: hidden; 
                    text-overflow: ellipsis;
                    color: {style['text']};
                ">No track playing</div>
                <div id="overlay-artist-name" style="
                    font-size: 12px; 
                    color: {style['secondary']};
                    white-space: nowrap; 
                    overflow: hidden; 
                    text-overflow: ellipsis;
                ">-</div>
            </div>
            
            <!-- Progress Bar -->
            <div style="flex: 1; min-width: 100px;">
                <div style="display: flex; justify-content: space-between; font-size: 10px; color: {style['secondary']}; margin-bottom: 4px;">
                    <span id="overlay-current-time">0:00</span>
                    <span id="overlay-duration">0:00</span>
                </div>
                <input type="range" id="overlay-progress" min="0" max="100" value="0" 
                       oninput="onOverlaySeek(this.value)"
                       style="
                           width: 100%;
                           height: 4px;
                           background: rgba(255,255,255,0.2);
                           border-radius: 2px;
                           outline: none;
                           cursor: pointer;
                       ">
            </div>
            
            <!-- Volume Control -->
            <div style="display: flex; align-items: center; gap: 8px; min-width: 80px;">
                <button onclick="toggleOverlayMute()" style="
                    background: none;
                    border: none;
                    color: {style['secondary']};
                    cursor: pointer;
                    font-size: 14px;
                ">
                    <i id="overlay-volume-icon" class="fas fa-volume-up"></i>
                </button>
                <input type="range" id="overlay-volume" min="0" max="100" value="50" 
                       oninput="setOverlayVolume(this.value)"
                       style="
                           width: 60px;
                           height: 4px;
                           background: rgba(255,255,255,0.2);
                           border-radius: 2px;
                           outline: none;
                           cursor: pointer;
                       ">
            </div>
        </div>
    </div>
    
    <script>
        const showEta = {str(show_eta).lower()};
        const maxItems = {max_items};
        let nowPlayingTimeout = null;
        
        function connectWebSocket() {{
            const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
            const ws = new WebSocket(`${{protocol}}//${{window.location.host}}/ws/viewer/{username}`);
            
            ws.onmessage = event => handleWebSocketMessage(JSON.parse(event.data));
            ws.onclose = () => setTimeout(connectWebSocket, 3000);
            ws.onerror = error => console.error('WebSocket error:', error);
        }}
        
        function handleWebSocketMessage(data) {{
            if (data.type === 'queue_update') {{
                updateQueue(data.queue);
            }} else if (data.type === 'now_playing') {{
                showNowPlaying(data.request);
            }}
        }}

        // Function to fetch the queue via API
        async function fetchQueueData() {{
            try {{
                const response = await fetch(`/api/queue/{username}`);
                if (!response.ok) return;
                
                const data = await response.json();
                if (data.ok) {{
                    updateQueue(data.queue);
                }}
            }} catch (error) {{
                console.error('Error fetching queue data:', error);
            }}
        }}

        function showNowPlaying(track) {{
            const banner = document.getElementById('now-playing-banner');
            const details = document.getElementById('now-playing-details');
            
            details.innerHTML = `<strong>${{track.track_name}}</strong> by ${{track.artist_name}} (requested by ${{track.submitter_display}})`;
            banner.classList.add('visible');
            
            if (nowPlayingTimeout) clearTimeout(nowPlayingTimeout);
            
            nowPlayingTimeout = setTimeout(() => {{
                banner.classList.remove('visible');
            }}, 15000); // Show for 15 seconds
        }}
        
        function updateQueue(queue) {{
            const freeRequests = queue.filter(item => !item.is_paid);
            const paidRequests = queue.filter(item => item.is_paid);

            renderList(document.getElementById('freeQueueList'), document.getElementById('freeQueueCount'), freeRequests, 'free');
            renderList(document.getElementById('paidQueueList'), document.getElementById('paidQueueCount'), paidRequests, 'paid');
        }}

        function renderList(listContainer, countContainer, items, type) {{
            countContainer.textContent = `${{items.length}} song${{items.length !== 1 ? 's' : ''}}`;

            const displayedItemIds = new Set(items.slice(0, maxItems).map(item => item.id));
            
            // Remove items that are no longer in the queue
            listContainer.querySelectorAll('.queue-item').forEach(element => {{
                const itemId = element.dataset.id;
                if (!displayedItemIds.has(itemId)) {{
                    element.style.opacity = '0';
                    element.style.transform = 'translateX(20px)';
                    setTimeout(() => element.remove(), 300);
                }}
            }});

            // Add or update items
            items.slice(0, maxItems).forEach((item, index) => {{
                let element = listContainer.querySelector(`[data-id="${{item.id}}"]`);
                
                if (element) {{
                    // Element exists, just update its content
                    element.querySelector('.queue-number').textContent = index + 1;
                    const eta = item.eta_seconds;
                    const etaText = eta > 60 ? `~${{Math.round(eta / 60)}}m` : '<1m';
                    let metaHtml = `<span class="queue-submitter">by <strong>${{item.submitter_display}}</strong></span>`;
                    if (showEta) {{
                        metaHtml += `<span class="queue-eta">${{etaText}}</span>`;
                    }}
                    if (item.is_paid) {{
                        metaHtml += `<span class="queue-tip">$${{(item.amount_cents / 100).toFixed(0)}}</span>`;
                    }}
                    element.querySelector('.queue-meta').innerHTML = metaHtml;
                }} else {{
                    // Element is new, create and insert it
                    const itemClass = type === 'paid' ? 'queue-item paid-item new-item' : 'queue-item new-item';
                    const eta = item.eta_seconds;
                    const etaText = eta > 60 ? `~${{Math.round(eta / 60)}}m` : '<1m';
                    let metaHtml = `<span class="queue-submitter">by <strong>${{item.submitter_display}}</strong></span>`;
                    if (showEta) {{
                        metaHtml += `<span class="queue-eta">${{etaText}}</span>`;
                    }}
                    if (item.is_paid) {{
                        metaHtml += `<span class="queue-tip">$${{(item.amount_cents / 100).toFixed(0)}}</span>`;
                    }}

                    const newElementHTML = `
                        <div class="${{itemClass}}" data-id="${{item.id}}">
                            <div class="queue-number">${{index + 1}}</div>
                            <div class="queue-info">
                                <div class="queue-track">${{item.track_name}}</div>
                                <div class="queue-meta">${{metaHtml}}</div>
                            </div>
                        </div>`;
                    
                    const tempDiv = document.createElement('div');
                    tempDiv.innerHTML = newElementHTML;
                    const newElement = tempDiv.firstElementChild;

                    // Insert at the correct position
                    const referenceNode = listContainer.children[index];
                    listContainer.insertBefore(newElement, referenceNode);
                    
                    // Remove animation class after it runs
                    setTimeout(() => newElement.classList.remove('new-item'), 500);
                }}
            }});
            
            // Handle the empty/overflow message
            const emptyMessage = listContainer.querySelector('.empty-queue');
            if (emptyMessage) emptyMessage.remove();

            if (items.length === 0) {{
                const icon = type === 'paid' ? '⭐' : '🎵';
                const text = type === 'paid' ? 'Tip to jump the queue!' : 'No songs in queue';
                listContainer.innerHTML = `<div class="empty-queue"><div class="empty-icon">${{icon}}</div><div>${{text}}</div></div>`;
            }} else if (items.length > maxItems) {{
                let overflowEl = listContainer.querySelector('.overflow-message');
                if (!overflowEl) {{
                    overflowEl = document.createElement('div');
                    overflowEl.className = 'overflow-message';
                    overflowEl.style.cssText = `text-align: center; padding: 8px; color: {style['secondary']}; font-size: 12px;`;
                    listContainer.appendChild(overflowEl);
                }}
                overflowEl.textContent = `+${{items.length - maxItems}} more...`;
            }} else {{
                const overflowEl = listContainer.querySelector('.overflow-message');
                if (overflowEl) overflowEl.remove();
            }}
        }}
        
        // Overlay Mini Player Functions
        let overlayCurrentPlayer = null; // 'spotify', 'youtube', 'custom'
        let overlayIsPlaying = false;
        
        function showOverlayPlayer(trackName, artistName, platform) {{
            const player = document.getElementById('overlay-mini-player');
            const trackElement = document.getElementById('overlay-track-name');
            const artistElement = document.getElementById('overlay-artist-name');
            
            trackElement.textContent = trackName;
            artistElement.textContent = artistName || 'Unknown Artist';
            overlayCurrentPlayer = platform;
            
            player.style.display = 'block';
            updateOverlayPlayButton(true);
        }}
        
        function hideOverlayPlayer() {{
            const player = document.getElementById('overlay-mini-player');
            player.style.display = 'none';
            overlayCurrentPlayer = null;
            overlayIsPlaying = false;
        }}
        
        function toggleOverlayPlayback() {{
            if (!overlayCurrentPlayer) return;
            
            // Send message to parent window (main dashboard) to toggle playback
            if (window.parent && window.parent !== window) {{
                window.parent.postMessage({{
                    type: 'overlay_toggle_playback',
                    platform: overlayCurrentPlayer
                }}, '*');
            }}
        }}
        
        function updateOverlayPlayButton(isPlaying) {{
            const button = document.getElementById('overlay-play-btn');
            const icon = button.querySelector('i');
            overlayIsPlaying = isPlaying;
            
            if (isPlaying) {{
                icon.className = 'fas fa-pause';
            }} else {{
                icon.className = 'fas fa-play';
            }}
        }}
        
        function onOverlaySeek(percentage) {{
            if (!overlayCurrentPlayer) return;
            
            // Send message to parent window to seek
            if (window.parent && window.parent !== window) {{
                window.parent.postMessage({{
                    type: 'overlay_seek',
                    platform: overlayCurrentPlayer,
                    percentage: percentage
                }}, '*');
            }}
        }}
        
        function setOverlayVolume(volume) {{
            if (!overlayCurrentPlayer) return;
            
            // Update volume icon
            const icon = document.getElementById('overlay-volume-icon');
            if (volume == 0) {{
                icon.className = 'fas fa-volume-mute';
            }} else if (volume < 50) {{
                icon.className = 'fas fa-volume-down';
            }} else {{
                icon.className = 'fas fa-volume-up';
            }}
            
            // Send message to parent window to set volume
            if (window.parent && window.parent !== window) {{
                window.parent.postMessage({{
                    type: 'overlay_volume',
                    platform: overlayCurrentPlayer,
                    volume: volume
                }}, '*');
            }}
        }}
        
        function toggleOverlayMute() {{
            const volumeSlider = document.getElementById('overlay-volume');
            const currentVolume = parseInt(volumeSlider.value);
            
            if (currentVolume > 0) {{
                volumeSlider.dataset.previousVolume = currentVolume;
                volumeSlider.value = 0;
                setOverlayVolume(0);
            }} else {{
                const previousVolume = volumeSlider.dataset.previousVolume || 50;
                volumeSlider.value = previousVolume;
                setOverlayVolume(previousVolume);
            }}
        }}
        
        function formatTime(milliseconds) {{
            const totalSeconds = Math.floor(milliseconds / 1000);
            const hours = Math.floor(totalSeconds / 3600);
            const minutes = Math.floor((totalSeconds % 3600) / 60);
            const seconds = totalSeconds % 60;
            
            if (hours > 0) {{
                return `${{hours}}:${{minutes.toString().padStart(2, '0')}}:${{seconds.toString().padStart(2, '0')}}`;
            }} else {{
                return `${{minutes}}:${{seconds.toString().padStart(2, '0')}}`;
            }}
        }}
        
        function updateOverlayProgress(currentTime, duration) {{
            const progressSlider = document.getElementById('overlay-progress');
            const currentTimeElement = document.getElementById('overlay-current-time');
            const durationElement = document.getElementById('overlay-duration');
            
            if (duration && duration > 0) {{
                const percentage = (currentTime / duration) * 100;
                progressSlider.value = percentage;
                
                currentTimeElement.textContent = formatTime(currentTime);
                durationElement.textContent = formatTime(duration);
            }}
        }}
        
        
        // Listen for messages from parent window (dashboard)
        window.addEventListener('message', function(event) {{
            if (event.data.type === 'player_update') {{
                if (event.data.action === 'play') {{
                    showOverlayPlayer(event.data.trackName, event.data.artistName, event.data.platform);
                }} else if (event.data.action === 'pause') {{
                    updateOverlayPlayButton(false);
                }} else if (event.data.action === 'resume') {{
                    updateOverlayPlayButton(true);
                }} else if (event.data.action === 'stop') {{
                    hideOverlayPlayer();
                }} else if (event.data.action === 'progress') {{
                    updateOverlayProgress(event.data.currentTime, event.data.duration);
                }}
            }}
        }});

        // Initial setup
        connectWebSocket();
        fetchQueueData(); // Fetch data immediately on load
        setInterval(fetchQueueData, 3000); // Fetch data every 3 seconds
    </script>
</body>
</html>
"""

@app.get("/healthcheck")
async def healthcheck(db: AsyncSession = Depends(get_db)):
    status = {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "version": "2.0.0",
        "services": {
            "database": DB_AVAILABLE,
            "redis": REDIS_AVAILABLE,
            "spotify": bool(SPOTIFY_CLIENT_ID),
            "stripe": bool(STRIPE_SECRET_KEY),
            "twitch": bool(TWITCH_CLIENT_ID)
        }
    }
    
    if DB_AVAILABLE and db:
        try:
            await db.execute(select(1))
            status["services"]["database_connection"] = True
        except:
            status["services"]["database_connection"] = False
            status["status"] = "degraded"
    
    return status

@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    if request.url.path.startswith("/api/"):
        return JSONResponse(
            status_code=exc.status_code,
            content={"ok": False, "error": exc.detail}
        )
    # For non-API routes, return a simple HTML response for the error
    return HTMLResponse(
        content=f"<h1>{exc.status_code}: {exc.detail}</h1>", 
        status_code=exc.status_code
    )

@app.exception_handler(500)
async def internal_error_handler(request: Request, exc: Exception):
    logger.error(f"Internal error: {exc}", exc_info=True)
    if request.url.path.startswith("/api/"):
        return JSONResponse(
            status_code=500,
            content={"ok": False, "error": "Internal server error"}
        )
    return HTMLResponse(
        content="<h1>500: Internal Server Error</h1>",
        status_code=500
    )

@app.post("/api/admin/login")
async def admin_login(
    request: Request,
    password: str = Form(...),
    db: AsyncSession = Depends(get_db)
):
    ip = request.client.host
    user_agent = request.headers.get("user-agent", "Unknown")
    
    can_attempt = await check_admin_attempts(ip, db)
    if not can_attempt:
        await log_admin_attempt(
            ip=ip,
            action="login_blocked",
            success=False,
            user_agent=user_agent,
            details={"reason": "rate_limited"},
            db=db
        )
        raise HTTPException(status_code=403, detail="Too many failed attempts. Try again later.")
    
    if password != ADMIN_PASSWORD:
        await log_admin_attempt(
            ip=ip,
            action="login_failed",
            success=False,
            user_agent=user_agent,
            details={"reason": "invalid_password"},
            db=db
        )
        raise HTTPException(status_code=401, detail="Invalid password")
    
    await log_admin_attempt(
        ip=ip,
        action="login_success",
        success=True,
        user_agent=user_agent,
        db=db
    )
    
    session_token = create_admin_session()
    response = RedirectResponse(url="/admin", status_code=303)
    response.set_cookie(
        "admin_session",
        session_token,
        max_age=86400*7,
        httponly=True,
        secure=True,
        samesite="strict"
    )
    return response

@app.post("/api/admin/logout")
async def admin_logout():
    response = RedirectResponse(url="/admin/login", status_code=303)
    response.delete_cookie("admin_session")
    return response

@app.post("/api/admin/withdrawals/{withdrawal_id}/approve")
async def approve_withdrawal(
    withdrawal_id: str,
    request: Request = None,
    db: AsyncSession = Depends(get_db)
):
    if not await get_admin_user(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(Withdrawal).where(
                and_(
                    Withdrawal.id == withdrawal_id,
                    Withdrawal.status == "pending"
                )
            ).options(selectinload(Withdrawal.user))
        )
        withdrawal = result.scalar_one_or_none()
        
        if not withdrawal:
            raise HTTPException(status_code=404, detail="Withdrawal not found")
        
        withdrawal.status = "approved"
        withdrawal.processed_at = datetime.utcnow()
        
        transaction = TransactionLog(
            user_id=withdrawal.user_id,
            transaction_type="withdrawal_completed",
            amount_cents=-withdrawal.amount_cents,
            balance_after_cents=withdrawal.user.balance_cents,
            description="Withdrawal approved and processed",
            withdrawal_id=withdrawal.id
        )
        db.add(transaction)
        
        await create_notification(
            user_id=str(withdrawal.user_id),
            title="Withdrawal Approved",
            message=f"Your withdrawal of ${withdrawal.amount_cents / 100:.2f} has been approved and processed.",
            notification_type="success",
            icon="fas fa-check-circle",
            db=db
        )
        
        await db.commit()
        
        await log_admin_attempt(
            ip=request.client.host,
            action=f"withdrawal_approved",
            success=True,
            user_agent=request.headers.get("user-agent"),
            details={
                "withdrawal_id": withdrawal_id,
                "amount": withdrawal.amount_cents,
                "user": withdrawal.user.username
            },
            db=db
        )
        
        return {"ok": True, "message": "Withdrawal approved"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/admin/withdrawals/{withdrawal_id}/reject")
async def reject_withdrawal(
    withdrawal_id: str,
    notes: str = None,
    request: Request = None,
    db: AsyncSession = Depends(get_db)
):
    if not await get_admin_user(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(Withdrawal).where(
                and_(
                    Withdrawal.id == withdrawal_id,
                    Withdrawal.status == "pending"
                )
            ).options(selectinload(Withdrawal.user))
        )
        withdrawal = result.scalar_one_or_none()
        if not withdrawal:
            raise HTTPException(status_code=404, detail="Withdrawal not found")
        
        withdrawal.status = "rejected"
        withdrawal.processed_at = datetime.utcnow()
        withdrawal.admin_notes = notes or "Rejected"
        
        withdrawal.user.balance_cents += withdrawal.amount_cents
        
        transaction = TransactionLog(
            user_id=withdrawal.user_id,
            transaction_type="withdrawal_reversed",
            amount_cents=withdrawal.amount_cents,
            balance_after_cents=withdrawal.user.balance_cents,
            description="Withdrawal rejected - funds returned",
            withdrawal_id=withdrawal.id
        )
        db.add(transaction)
        
        await create_notification(
            user_id=str(withdrawal.user_id),
            title="Withdrawal Rejected",
            message=f"Your withdrawal request was rejected. Reason: {notes or 'Contact support'}",
            notification_type="warning",
            icon="fas fa-exclamation-circle",
            db=db
        )
        
        await db.commit()
        
        await log_admin_attempt(
            ip=request.client.host,
            action=f"withdrawal_rejected",
            success=True,
            user_agent=request.headers.get("user-agent"),
            details={
                "withdrawal_id": withdrawal_id,
                "amount": withdrawal.amount_cents,
                "user": withdrawal.user.username,
                "reason": notes
            },
            db=db
        )
        
        return {"ok": True, "message": "Withdrawal rejected"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.post("/api/admin/logout")
async def admin_logout(response: Response):
    response.delete_cookie("admin_session")
    return RedirectResponse(url="/admin/login", status_code=303)

@app.post("/api/admin/withdrawals/{withdrawal_id}/approve")
async def approve_withdrawal(
    withdrawal_id: str,
    notes: str = None,
    request: Request = None,
    db: AsyncSession = Depends(get_db)
):
    if not await get_admin_user(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    
    if DB_AVAILABLE and db:
        result = await db.execute(
            select(Withdrawal).where(
                and_(
                    Withdrawal.id == withdrawal_id,
                    Withdrawal.status == "pending"
                )
            ).options(selectinload(Withdrawal.user))
        )
        withdrawal = result.scalar_one_or_none()
        if not withdrawal:
            raise HTTPException(status_code=404, detail="Withdrawal not found")
        
        withdrawal.status = "completed"
        withdrawal.processed_at = datetime.utcnow()
        withdrawal.admin_notes = notes or "Approved"
        
        transaction = TransactionLog(
            user_id=withdrawal.user_id,
            transaction_type="withdrawal_completed",
            amount_cents=-withdrawal.amount_cents,
            balance_after_cents=withdrawal.user.balance_cents,
            description="Withdrawal processed",
            withdrawal_id=withdrawal.id
        )
        db.add(transaction)
        
        await create_notification(
            user_id=str(withdrawal.user_id),
            title="Withdrawal Processed",
            message=f"Your withdrawal of ${withdrawal.amount_cents / 100:.2f} has been sent!",
            notification_type="financial",
            icon="fas fa-check-circle",
            db=db
        )
        
        await db.commit()
        
        await log_admin_attempt(
            ip=request.client.host,
            action=f"withdrawal_approved",
            success=True,
            user_agent=request.headers.get("user-agent"),
            details={
                "withdrawal_id": withdrawal_id,
                "amount": withdrawal.amount_cents,
                "user": withdrawal.user.username
            },
            db=db
        )
        
        return {"ok": True, "message": "Withdrawal approved"}
    else:
        raise HTTPException(status_code=503, detail="Database unavailable")

@app.get("/healthcheck")
async def healthcheck(db: AsyncSession = Depends(get_db)):
    status = {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "version": "2.0.0",
        "services": {
            "database": DB_AVAILABLE,
            "redis": REDIS_AVAILABLE,
            "spotify": bool(SPOTIFY_CLIENT_ID),
            "stripe": bool(STRIPE_SECRET_KEY),
            "twitch": bool(TWITCH_CLIENT_ID)
        }
    }
    
    if DB_AVAILABLE and db:
        try:
            await db.execute(select(1))
            status["services"]["database_connection"] = True
        except:
            status["services"]["database_connection"] = False
            status["status"] = "degraded"
    
    return status

@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    if request.url.path.startswith("/api/"):
        return JSONResponse(
            status_code=exc.status_code,
            content={"ok": False, "error": exc.detail}
        )
    # For non-API routes, return a simple HTML response for the error
    return HTMLResponse(
        content=f"<h1>{exc.status_code}: {exc.detail}</h1>", 
        status_code=exc.status_code
    )

@app.exception_handler(500)
async def internal_error_handler(request: Request, exc: Exception):
    logger.error(f"Internal error: {exc}", exc_info=True)
    if request.url.path.startswith("/api/"):
        return JSONResponse(
            status_code=500,
            content={"ok": False, "error": "Internal server error"}
        )
    return HTMLResponse(
        content="""
        <html>
        <head><title>Error - streambeatz</title><link rel="icon" type="image/x-icon" href="/favicon.ico"></head>
        <body style="background: #0a0a0a; color: white; display: flex; align-items: center; justify-content: center; height: 100vh; font-family: sans-serif;">
            <div style="text-align: center;">
                <h1 style="font-size: 48px; margin-bottom: 16px;">😵 Oops!</h1>
                <p style="font-size: 20px; color: #888;">Something went wrong. Please try again later.</p>
                <a href="/" style="color: #8b5cf6; text-decoration: none; margin-top: 20px; display: inline-block;">← Go Home</a>
            </div>
        </body>
        </html>
        """,
        status_code=500
    )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
