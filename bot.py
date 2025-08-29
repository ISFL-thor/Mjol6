import discord
from discord.ui import View, Button
from discord.ext import commands
import asyncio
import os
import random
import json
import logging
import csv
from database import (
    init_db, get_user, add_xp, update_level, register_forum_username,
    get_leaderboard, get_registered_user, is_channel_excluded, exclude_channel, include_channel,
    get_all_guild_xp, reset_all_xp, set_champion_role,
    get_champion_role, clear_champion_roles, get_portal_id,
    increment_champion_wins, get_champion_wins, get_registration_stats,
    set_last_champion, get_last_champion,
    register_forum_username, is_channel_excluded, get_top_unregistered_users,
    get_role_xp_mode, get_role_xp_rules, add_role_xp_rule,
    remove_role_xp_rule, clear_role_xp_rules, is_username_taken, add_champion_exclude_role,
    remove_champion_exclude_role, get_champion_exclude_roles, xp_to_next_level, breakdown_total_xp, DB_PATH,
    calculate_level, should_prompt_registration, get_champion_channel, set_champion_channel, get_all_registered_users
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import pytz
from pytz import timezone
from datetime import datetime, timedelta
import sqlite3
import aiohttp

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

with open("config.json") as f:
    CONFIG = json.load(f)

XP_COOLDOWN = CONFIG["xp_cooldown_seconds"]
XP_RANGE = (CONFIG["xp_per_message_min"], CONFIG["xp_per_message_max"])
API_ENDPOINT = CONFIG["api_endpoint"]
AUTH_TOKEN = CONFIG["auth_token"]

intents = discord.Intents.default()
intents.messages = True
intents.message_content = True
intents.guilds = True
intents.members = True

bot = discord.Bot(intents=intents)
cooldowns = {}

conflict_notified = set()  # guild_id set to track already-notified conflicts

BOT_OWNER_ID = 337055089489477643

scheduler = AsyncIOScheduler(timezone=timezone("US/Eastern"))


@scheduler.scheduled_job("cron", day_of_week='mon', hour=0, minute=00)
async def weekly_reset():
    logger.info("🕛 Weekly reset triggered")
    try:
        await process_payouts()
    except Exception as e:
        logger.error(f"❌ Weekly payout process failed: {e}")

scheduler.start()


def week_commencing_label(guild_name: str) -> str:
    est = pytz.timezone("US/Eastern")
    now_est = datetime.now(est)
    monday = now_est - timedelta(days=now_est.weekday())
    return f"{guild_name} Discord Payout w/c {monday.strftime('%Y-%m-%d')}"


def is_admin_or_owner():
    async def predicate(ctx):
        if not ctx.guild:
            return False

        member = ctx.author if isinstance(ctx.author, discord.Member) else ctx.guild.get_member(ctx.author.id)
        return (
            member is not None and (
                member.id == BOT_OWNER_ID or member.guild_permissions.administrator
            )
        )
    return commands.check(predicate)


async def process_payouts(reset: bool = True):
    logger.info("💸 Starting weekly payout process")

    now = datetime.now().strftime("%Y-%m-%d_%H-%M")
    all_data = get_all_guild_xp()
    logger.info(f"📊 Retrieved XP data for {len(all_data)} user-guild entries")

    # Build payouts per guild, only including users with level > 0 and a portal_id
    payouts_by_guild: dict[int, list[tuple[int, int]]] = {}
    for guild_id, user_id, level in all_data:
        if level <= 0:
            continue
        portal_id = get_portal_id(user_id)
        if portal_id is None:
            logger.info(f"🔎 Skipping user {user_id} in guild {guild_id} (no portal ID registered)")
            continue
        payouts_by_guild.setdefault(guild_id, []).append((user_id, level))

    # Process each guild
    for guild in bot.guilds:
        logger.info(f"🔍 Processing guild: {guild.name} ({guild.id})")

        if guild.id not in payouts_by_guild:
            logger.info(f"📭 No payouts to process for {guild.name}")
            continue

        payouts = payouts_by_guild[guild.id]  # List[(user_id, level)]
        payouts.sort(key=lambda x: x[1], reverse=True)

        # --- CSV fallback/export (forum usernames) ---
        safe_name = guild.name.replace(" ", "_").replace("/", "-")
        filename = f"payouts_{safe_name}_{now}.csv"
        logger.info(f"📝 Writing payout CSV for {guild.name}: {filename}")

        with open(filename, mode='w', newline='', encoding='utf-8') as file:
            writer = csv.writer(file)
            writer.writerow(["username", "amount"])
            for user_id, level in payouts:
                reg = get_registered_user(user_id)  # {"forum_username": ..., "portal_id": ...}
                forum_username = reg["forum_username"] if reg else None
                if not forum_username:
                    logger.info(f"⚠️ Skipping user {user_id} (no registered forum username)")
                    continue
                amount = level * 100_000
                writer.writerow([forum_username, amount])
                logger.info(f"💰 Logged payout: {forum_username} - ${amount:,}")

        logger.info(f"💾 Finished saving payout CSV: {filename}")

        # --- Direct API payout (batched per guild) ---
        batch_label = week_commencing_label(guild.name)
        # Build transactions array from the same 'payouts' list
        transactions = []
        for user_id, level in payouts:
            reg = get_registered_user(user_id)
            portal_id = reg["portal_id"] if reg else None
            if not portal_id:
                # Should not happen because we filtered earlier, but double-check anyway
                logger.warning(f"🚫 No portal ID for user {user_id}; skipping API transaction")
                continue
            transactions.append({
                "uid": portal_id,
                "type": "other",
                "description": batch_label,
                "amount": level * 100_000,
                "groupName": batch_label,
            })

        if transactions:
            payload = {"transactions": transactions}
            logger.info(f"🌐 Sending {len(transactions)} transactions to API for {guild.name}")

            async with aiohttp.ClientSession(headers={"Authorization": f"Bearer {AUTH_TOKEN}"}) as session:
                try:
                    async with session.post(API_ENDPOINT, json=payload) as resp:
                        body = await resp.text()
                        if 200 <= resp.status < 300:
                            logger.info(f"✅ API payout success for {guild.name} (status {resp.status})")
                        else:
                            logger.error(f"❌ API payout failed for {guild.name} - Status {resp.status} Body: {body}")
                except Exception as e:
                    logger.error(f"❌ Exception during API payout for {guild.name}: {e}")
        else:
            logger.info(f"📭 No eligible transactions to send for {guild.name}")

        # --- Champion selection & announcement (unchanged) ---
        champion_role_id = get_champion_role(guild.id)
        if not champion_role_id:
            logger.info(f"👑 No champion role set for {guild.name}")
            continue

        if not payouts:
            logger.info(f"⚠️ No users to evaluate for champion in {guild.name}")
            continue

        excluded_roles = get_champion_exclude_roles(guild.id)
        logger.info(f"🚫 Champion exclusions for {guild.name}: "
                    f"{[guild.get_role(r).name for r in excluded_roles if guild.get_role(r)]}")

        eligible_user = None
        for user_id, level in payouts:
            member = guild.get_member(user_id)
            if not member:
                continue
            member_roles = {role.id for role in member.roles}
            if not member_roles.intersection(set(excluded_roles)):
                eligible_user = (user_id, level, member)
                break

        if not eligible_user:
            logger.info(f"⚠️ No eligible users found for champion in {guild.name}")
            continue

        top_user_id, top_level, top_member = eligible_user
        champion_role = guild.get_role(champion_role_id)

        if not champion_role:
            logger.warning(f"❌ Champion role ID {champion_role_id} not found in {guild.name}")
            continue

        if not top_member:
            logger.warning(f"❌ Top member {top_user_id} not found in {guild.name}")
            continue

        last_champ_id = get_last_champion(guild.id)
        if last_champ_id and last_champ_id != top_user_id:
            last_champ = guild.get_member(last_champ_id)
            if last_champ and champion_role in last_champ.roles:
                try:
                    await last_champ.remove_roles(champion_role, reason="Champion rotated")
                    logger.info(f"🗑️ Removed champion role from {last_champ.display_name} in {guild.name}")
                except discord.Forbidden:
                    logger.warning(f"❌ Missing permission to remove champion role from {last_champ.display_name} in {guild.name}")
                except discord.HTTPException as e:
                    logger.error(f"❌ Failed to remove champion role: {e}")

        try:
            await top_member.add_roles(champion_role, reason="Weekly champion")
            increment_champion_wins(guild.id, top_user_id)
            set_last_champion(guild.id, top_user_id)
            wins = get_champion_wins(guild.id, top_user_id)

            logger.info(f"👑 Assigned champion role to {top_member.display_name} in {guild.name} "
                        f"(Level {top_level}, {wins} win{'s' if wins != 1 else ''})")

            # Preferred announcement channel from DB (with fallback)
            channel_id = get_champion_channel(guild.id)
            channel = None
            if channel_id:
                channel = guild.get_channel(channel_id)
                if channel and not channel.permissions_for(guild.me).send_messages:
                    logger.warning(f"⚠️ No permission in configured channel {channel.name} ({channel.id}) for {guild.name}")
                    channel = None
            if not channel:
                channel = guild.system_channel or next(
                    (c for c in guild.text_channels if c.permissions_for(guild.me).send_messages), None
                )

            if channel:
                await channel.send(
                    f"👑 Congratulations {top_member.mention}, you are this week's Champion with Level {top_level}!\n"
                    f"🏆 You've now held the title {wins} {'time' if wins == 1 else 'times'}."
                )
                logger.info(f"📣 Champion announcement sent in {channel.name} ({channel.id})")

        except discord.Forbidden:
            logger.warning(f"❌ Missing permission to assign champion role in {guild.name}")
        except discord.HTTPException as e:
            logger.error(f"❌ Failed to assign champion role in {guild.name}: {e}")

    # Only reset when running the real weekly job
    if reset:
        reset_all_xp()
        logger.info("🔁 XP and level data reset across all servers.")
    else:
        logger.info("🧪 Test run: XP/levels were NOT reset.")


@bot.event
async def on_ready():
    logger.info(f"✅ Logged in as {bot.user}")
    init_db()
    logger.info("📦 Database initialized")


@bot.event
async def on_message(message):
    if message.author.bot or not message.guild:
        return

    guild_id = message.guild.id
    user_id = message.author.id
    channel_id = message.channel.id

    if is_channel_excluded(guild_id, channel_id):
        logger.info(f"⛔ Channel {channel_id} in guild {guild_id} is excluded from XP.")
        return

    if guild_id in cooldowns and user_id in cooldowns[guild_id]:
        logger.info(f"⏱️ Skipping XP for {user_id} in guild {guild_id} (cooldown active)")
        return

    role_mode = get_role_xp_mode(guild_id)
    role_rules = get_role_xp_rules(guild_id)

    if role_mode == "include":
        if not any(role.id in role_rules for role in message.author.roles):
            logger.info(f"🔒 Skipping XP for {user_id} in guild {guild_id} (not in included roles)")
            return
    elif role_mode == "exclude":
        if any(role.id in role_rules for role in message.author.roles):
            logger.info(f"🔒 Skipping XP for {user_id} in guild {guild_id} (in excluded role)")
            return
    elif role_mode == "conflict":
            logger.warning(f"⚠️ Conflicting include/exclude roles detected in guild {guild_id}. No XP granted.")

            if guild_id not in conflict_notified:
                conflict_notified.add(guild_id)

                alert_message = (
                    "⚠️ **XP role configuration conflict detected!**\n"
                    "You have both 'include' and 'exclude' roles set, which is not allowed.\n\n"
                    "**To resolve this:**\n"
                    "• Use `/clear_xp_roles` to reset all XP role filters\n"
                    "• Then, use `/add_xp_role` again to set either *only* include roles **or** *only* exclude roles.\n\n"
                    "Users will not earn XP until this is fixed."
                )

                alert_channel = message.guild.system_channel or next(
                    (c for c in message.guild.text_channels if c.permissions_for(message.guild.me).send_messages), None
                )
                if alert_channel:
                    await alert_channel.send(alert_message)

            return

    xp_gain = random.randint(*XP_RANGE)
    add_xp(user_id, guild_id, xp_gain)
    logger.info(f"➕ Gave {xp_gain} XP to user {user_id} in guild {guild_id}")

    data = get_user(user_id, guild_id)
    if not data:
        return

    xp, level = data
    new_level = calculate_level(xp)

    if new_level > level:
        update_level(user_id, guild_id, new_level)
#        await message.channel.send(f"🎉 {message.author.mention} has leveled up to **Level {new_level}**!")
        logger.info(f"🚀 User {user_id} leveled up to {new_level} in guild {guild_id}")

    # Prompt unregistered users
    if should_prompt_registration(user_id, guild_id):
        try:
            # Try sending a DM first
            await message.author.send(
                "Hey, sorry for DMing out of the blue but you haven’t linked your ISFL forum username yet. We pay users"
                " league cash for their activity and participation in our discord, but cannot do so if your username is"
                " not linked to your discord account. "
                "Please use the `/register` command to link your username and make sure you are eligible for payouts. "
                "You need to use the command in the ISFL or Rookie Discord server bot channels. **The register command "
                "DOES NOT WORK IN THIS DM** If you are having issues registering please contact Thor or an RM "
            )
            logger.info(f"📩 Prompted unregistered user {user_id} via DM in guild {guild_id}")
        except discord.Forbidden:
            # If DMs are disabled, fallback to channel prompt
            try:
                await message.channel.send(
                    f"Hey {message.author.mention}, you haven’t linked your forum username. We pay users league cash "
                    f"for their activity in discord, but cannot do so if your username is not linked."
                    f"Use the `/register` command in the bot channel to make sure you can receive Discord payouts. "
                    f" This message will self-delete after 20 seconds.",
                    delete_after=20
                )
                logger.info(f"🔔 Prompted unregistered user {user_id} in channel fallback for guild {guild_id}")
            except Exception as e:
                logger.warning(
                    f"⚠️ Could not prompt {user_id} for registration in channel (fallback) in guild {guild_id}: {e}")
        except Exception as e:
            logger.warning(f"⚠️ Unexpected error trying to DM {user_id} in guild {guild_id}: {e}")

    if guild_id not in cooldowns:
        cooldowns[guild_id] = {}
    cooldowns[guild_id][user_id] = True
    await asyncio.sleep(XP_COOLDOWN)
    cooldowns[guild_id].pop(user_id, None)


@bot.slash_command(name="register", description="Link your forum username")
@discord.option("username", str, description="Your forum username")
@discord.option("target", discord.Member, description="Tag a user to register on their behalf (RM/HO Only)", required=False)
async def register(ctx: discord.ApplicationContext, username: str, target: discord.Member = None):
    await ctx.defer(ephemeral=True)

    # Default to registering the author unless a target is specified and permission is granted
    is_admin = (
            ctx.author.id == BOT_OWNER_ID
            or ctx.author.guild_permissions.administrator
    )
    registering_user = ctx.author if target is None else target

    if target and not is_admin:
        logger.info(f"⛔️ Unauthorized registration attempt by {ctx.author.id} for {target.id}")
        await ctx.respond("❌ You don't have permission to register another user.", ephemeral=True)
        return

    existing = get_registered_user(registering_user.id)
    if existing and existing["forum_username"] and existing["portal_id"]:
        logger.info(
            f"🔁 User {registering_user.id} ({registering_user.display_name}) already registered as {existing['forum_username']}")
        await ctx.respond(
            f"ℹ️ {registering_user.mention} is already registered as `{existing['forum_username']}`.",
            ephemeral=True
        )
        return

    logger.info(f"🛂 Registration attempt by {ctx.author.id} ({ctx.author.display_name}) "
                f"for {registering_user.id} ({registering_user.display_name}) with forum username '{username}'")

    async with aiohttp.ClientSession() as session:
        try:
            logger.info("🌐 Fetching username validation data from ISFL portal API")
            async with session.get("https://portal.sim-football.com/api/isfl/v1/bank/header-info") as resp:
                if resp.status != 200:
                    logger.warning(f"⚠️ Validation API returned unexpected status code {resp.status}")
                    await ctx.respond("⚠️ Could not validate the username at this time. Try again later.", ephemeral=True)
                    return
                data = await resp.json()
                logger.info(f"✅ Successfully retrieved {len(data)} entries from validation API")
        except Exception as e:
            logger.error(f"❌ Error fetching username validation data: {e}")
            await ctx.respond("⚠️ Could not contact validation server. Try again later.", ephemeral=True)
            return

    # Build mapping of lowercase usernames to full entries
    user_map = {
        entry["username"].lower(): entry
        for entry in data if "username" in entry and "uid" in entry
    }

    logger.info(f"🔎 Validating submitted username '{username}' against portal entries")

    matched = user_map.get(username.lower())
    if not matched:
        logger.info(f"❌ Username '{username}' not found in portal API")
        await ctx.respond(
            f"❌ The username `{username}` was not found. Please make sure it matches your forum username.",
            ephemeral=True
        )
        return

    canonical_username = matched["username"]
    portal_id = matched["uid"]

    if is_username_taken(canonical_username, registering_user.id):
        logger.info(f"⛔ Username '{canonical_username}' already registered to another Discord user")
        await ctx.respond(
            f"❌ The username `{canonical_username}` is already registered to a different Discord user. If this is"
            " a mistake, contact Thor.",
            ephemeral=True
        )
        return

    register_forum_username(registering_user.id, canonical_username, portal_id)
    logger.info(f"✅ Registered '{canonical_username}' (Portal ID {portal_id}) to Discord user {registering_user.id} ({registering_user.display_name})")

    if registering_user == ctx.author:
        await ctx.respond(f"✅ Registered `{canonical_username}` to {ctx.author.mention}", ephemeral=True)
    else:
        await ctx.respond(
            f"✅ Successfully registered `{canonical_username}` to {registering_user.mention} on their behalf.",
            ephemeral=True
        )


@bot.slash_command(name="rank", description="Check your or another user's level, XP, and leaderboard rank")
@discord.option("member", discord.Member, description="The member to check (leave blank to check yourself)", required=False)
async def rank(ctx: discord.ApplicationContext, member: discord.Member = None):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return

    member = member or ctx.author
    logger.info(f"📥 /rank command invoked for {member.id} ({member.display_name}) in guild {ctx.guild.id} ({ctx.guild.name})")

    data = get_user(member.id, ctx.guild.id)
    if not data:
        logger.info(f"ℹ️ User {member.id} has no XP data in guild {ctx.guild.id}")
        await ctx.respond(f"{member.mention} hasn't earned any XP yet!")
        return

    total_xp, _ = data
    level, xp_into_level, xp_needed = breakdown_total_xp(total_xp)
    total_required = xp_into_level + xp_needed
    progress = xp_into_level / total_required
    percent = progress * 100

    # Progress bar visual
    bar_length = 20
    filled = int(bar_length * progress)
    progress_bar = "🟩" * filled + "⬜" * (bar_length - filled)

    # Leaderboard position
    all_users = get_leaderboard(ctx.guild.id)
    rank_position = next((i + 1 for i, (uid, _, _) in enumerate(all_users) if uid == member.id), None)

    # Champion stats (if enabled)
    champ_enabled = get_champion_role(ctx.guild.id) is not None
    champ_wins = get_champion_wins(ctx.guild.id, member.id) if champ_enabled else None

    # Build embed
    embed = discord.Embed(
        title=f"🏅 {member.display_name}'s Rank",
        color=discord.Color.gold()
    )
    embed.set_thumbnail(url=member.avatar.url if member.avatar else member.default_avatar.url)

    embed.add_field(name="Level", value=f"`{level}`", inline=True)
    embed.add_field(name="Total XP", value=f"`{total_xp:,}`", inline=True)
    embed.add_field(name="XP to Next Level", value=f"`{xp_needed:,}`", inline=True)

    embed.add_field(name="Progress", value=f"`{xp_into_level:,}/{total_required:,}` XP ({percent:.1f}%)\n{progress_bar}", inline=False)

    if rank_position:
        embed.add_field(name="Leaderboard Rank", value=f"`#{rank_position}`", inline=True)

    if champ_enabled:
        embed.add_field(
            name="🏆 Champion Wins",
            value=f"`{champ_wins}` time{'s' if champ_wins != 1 else ''}" if champ_wins else "`0` times",
            inline=True
        )

    # Registration status
    reg = get_registered_user(member.id)
    is_registered = reg and reg["forum_username"] and reg["portal_id"]

    embed.add_field(name="Registered", value="✅ Yes" if is_registered else "❌ No", inline=True)

    await ctx.respond(embed=embed)


@bot.slash_command(name="leaderboard", description="Top XP earners in this server")
async def leaderboard(ctx: discord.ApplicationContext):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    logger.info(f"📥 Received leaderboard request from {ctx.author} in guild {ctx.guild.name} ({ctx.guild.id})")

    all_users = get_leaderboard(ctx.guild.id)
    all_users = [(user_id, xp, level) for user_id, xp, level in all_users if xp > 0]
    if not all_users:
        logger.info(f"📉 No users found in leaderboard for guild {ctx.guild.name} ({ctx.guild.id})")
        await ctx.respond("No users on the leaderboard yet.")
        return

    per_page = 10
    total_pages = (len(all_users) + per_page - 1) // per_page
    logger.info(f"📊 Leaderboard fetched with {len(all_users)} entries, {total_pages} total pages")

    def format_embed(page: int):
        start = page * per_page
        end = start + per_page
        entries = all_users[start:end]
        description = ""

        for i, (user_id, xp, level) in enumerate(entries, start=start + 1):
            member = ctx.guild.get_member(user_id)
            name = member.display_name if member else f"<@{user_id}>"
            description += f"**{i}.** {name} - Level {level} ({xp} XP)\n"

        logger.info(f"📄 Rendered leaderboard page {page + 1}/{total_pages}")
        return discord.Embed(
            title=f"🏆 Leaderboard (Page {page + 1}/{total_pages})",
            description=description or "No users found."
        )

    class LeaderboardView(View):
        def __init__(self):
            super().__init__(timeout=600)
            self.page = 0
            self.message = None

            self.prev_button = Button(label="⏮️ Prev", style=discord.ButtonStyle.secondary)
            self.next_button = Button(label="⏭️ Next", style=discord.ButtonStyle.secondary)

            self.prev_button.callback = self.prev_page
            self.next_button.callback = self.next_page

            self.add_item(self.prev_button)
            self.add_item(self.next_button)
            logger.info(f"🛠️ Pagination buttons initialized for leaderboard view")

        async def prev_page(self, interaction: discord.Interaction):
            if self.page > 0:
                self.page -= 1
                logger.info(f"⬅️ Leaderboard: {ctx.author} navigated to page {self.page + 1}")
                await interaction.response.edit_message(embed=format_embed(self.page), view=self)

        async def next_page(self, interaction: discord.Interaction):
            if self.page < total_pages - 1:
                self.page += 1
                logger.info(f"➡️ Leaderboard: {ctx.author} navigated to page {self.page + 1}")
                await interaction.response.edit_message(embed=format_embed(self.page), view=self)

    if total_pages == 1:
        logger.info(f"📘 Only one leaderboard page needed — sending without buttons")
        await ctx.respond(embed=format_embed(0))
    else:
        logger.info(f"📚 Sending leaderboard page 1 with pagination view")
        view = LeaderboardView()
        await ctx.respond(embed=format_embed(0), view=view)


@bot.slash_command(name="submit_levels", description="Manually process and reset levels")
@is_admin_or_owner()
async def submit_levels(ctx: discord.ApplicationContext):
    logger.info(f"📥 /submit_levels triggered by {ctx.author} in guild {ctx.guild.name} ({ctx.guild.id})")

    class ConfirmResetView(discord.ui.View):
        def __init__(self):
            super().__init__(timeout=30)
            self.value = None

        @discord.ui.button(label="✅ Confirm", style=discord.ButtonStyle.danger)
        async def confirm(self, button: discord.ui.Button, interaction: discord.Interaction):
            if interaction.user.id != ctx.author.id:
                await interaction.response.send_message("You aren't allowed to confirm this.", ephemeral=True)
                return
            self.value = True
            self.stop()
            await interaction.response.edit_message(content="🔁 Processing payout and level reset...", view=None)

        @discord.ui.button(label="❌ Cancel", style=discord.ButtonStyle.secondary)
        async def cancel(self, button: discord.ui.Button, interaction: discord.Interaction):
            if interaction.user.id != ctx.author.id:
                await interaction.response.send_message("You aren't allowed to cancel this.", ephemeral=True)
                return
            self.value = False
            self.stop()
            await interaction.response.edit_message(content="❌ Cancelled level reset.", view=None)

    view = ConfirmResetView()
    await ctx.respond("⚠️ Are you sure you want to reset levels and process payouts?", view=view, ephemeral=True)

    timeout = await view.wait()
    if timeout:
        await ctx.followup.send("⏰ Timed out. No action was taken.", ephemeral=True)
        logger.info("⏱️ Submit_levels confirmation timed out.")
    elif view.value:
        await process_payouts()
        await ctx.followup.send("✅ Manual submission complete.", ephemeral=True)
        logger.info(f"🔁 Manual XP submission and reset complete for guild {ctx.guild.name} ({ctx.guild.id})")


@bot.slash_command(name="registration_count", description="Show how many users are fully registered")
async def registration_count(ctx: discord.ApplicationContext):
    await ctx.defer()

    (
        total,
        registered,
        registered_xp,
        unregistered_xp,
        prompted_unreg,
        unprompted_unreg,
        unregistered_levels,
        registered_levels,
        registered_after_prompt
    ) = get_registration_stats()

    if total == 0:
        await ctx.respond("📊 No users found in the database.")
        return

    unregistered = total - registered
    percent_registered = (registered / total) * 100
    percent_unregistered = 100 - percent_registered

    avg_reg_xp = registered_xp // registered if registered else 0
    avg_unreg_xp = unregistered_xp // unregistered if unregistered else 0
    missed_payout = unregistered_levels * 100_000
    successful_payout = registered_levels * 100_000

    # Graph bar visual (20 segments)
    bar_segments = 20
    filled = round((registered / total) * bar_segments)
    bar = "🟩" * filled + "🟥" * (bar_segments - filled)

    embed = discord.Embed(
        title="📋 Registration Overview",
        description=(
            f"**{percent_registered:.1f}%** of users are fully registered.\n\n"
            f"{bar}"
        ),
        color=discord.Color.green() if percent_registered >= 75 else discord.Color.orange()
    )

    embed.add_field(name="👥 Total Users", value=f"{total}", inline=True)
    embed.add_field(name="✅ Registered", value=f"{registered}", inline=True)
    embed.add_field(name="❌ Unregistered", value=f"{unregistered}", inline=True)

    embed.add_field(name="💾 Registered XP", value=f"{registered_xp:,}", inline=True)
    embed.add_field(name="🗃️ Unregistered XP", value=f"{unregistered_xp:,}", inline=True)

    embed.add_field(name="📈 Avg XP (Reg)", value=f"{avg_reg_xp:,}", inline=True)
    embed.add_field(name="📉 Avg XP (Unreg)", value=f"{avg_unreg_xp:,}", inline=True)

    embed.add_field(name="💰 Missed Payouts", value=f"${missed_payout:,}", inline=True)
    embed.add_field(name="💸 Successful Payouts", value=f"${successful_payout:,}", inline=True)

    embed.add_field(name="🔔 Prompted Unregistered", value=f"{prompted_unreg}", inline=True)
    embed.add_field(name="🕳️ Never Prompted", value=f"{unprompted_unreg}", inline=True)
    embed.add_field(name="📬 Registered After Prompt", value=f"{registered_after_prompt}", inline=True)

    await ctx.respond(embed=embed)

@bot.slash_command(name="exclude_channel", description="Exclude a channel from XP tracking")
@is_admin_or_owner()
@discord.option("channel", discord.TextChannel, description="Channel to exclude")
async def exclude_channel_cmd(ctx: discord.ApplicationContext, channel: discord.TextChannel):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    exclude_channel(ctx.guild.id, channel.id)
    logger.info(f"🚫 Channel {channel.name} ({channel.id}) excluded from XP tracking in guild {ctx.guild.name} ({ctx.guild.id})")
    await ctx.respond(f"🚫 {channel.mention} excluded from XP tracking.")


@bot.slash_command(name="include_channel", description="Re-include a channel in XP tracking")
@is_admin_or_owner()
@discord.option("channel", discord.TextChannel, description="Channel to include")
async def include_channel_cmd(ctx: discord.ApplicationContext, channel: discord.TextChannel):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    include_channel(ctx.guild.id, channel.id)
    logger.info(f"✅ Channel {channel.name} ({channel.id}) re-included for XP tracking in guild {ctx.guild.name} ({ctx.guild.id})")
    await ctx.respond(f"✅ {channel.mention} included in XP tracking.")


@bot.slash_command(name="set_champion_role", description="Set the role to assign to the weekly champion")
@is_admin_or_owner()
@discord.option("role", discord.Role, description="Champion role to assign")
async def set_champion_role_cmd(ctx: discord.ApplicationContext, role: discord.Role):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    set_champion_role(ctx.guild.id, role.id)
    logger.info(f"👑 Champion role set to '{role.name}' ({role.id}) for guild {ctx.guild.name} ({ctx.guild.id})")
    await ctx.respond(f"👑 Champion role set to {role.name} for this server.")


@bot.slash_command(name="disable_champion", description="Disable champion role assignment")
@is_admin_or_owner()
async def disable_champion_cmd(ctx: discord.ApplicationContext):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    clear_champion_roles(ctx.guild.id)
    logger.info(f"❌ Champion role feature disabled for guild {ctx.guild.name} ({ctx.guild.id})")
    await ctx.respond("🚫 Champion role feature disabled.")


@bot.slash_command(name="add_xp_role", description="Add a role to the XP inclusion or exclusion list")
@is_admin_or_owner()
@discord.option("role", discord.Role, description="Role to add")
@discord.option("mode", str, choices=["include", "exclude"], description="XP rule mode")
async def add_xp_role(ctx: discord.ApplicationContext, role: discord.Role, mode: str):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    add_role_xp_rule(ctx.guild.id, role.id, mode)
    logger.info(f"➕ Added role '{role.name}' ({role.id}) to {mode} list for guild {ctx.guild.name} ({ctx.guild.id})")
    await ctx.respond(f"✅ Role `{role.name}` added to `{mode}` list.")


@bot.slash_command(name="remove_xp_role", description="Remove a role from XP rule list")
@is_admin_or_owner()
@discord.option("role", discord.Role, description="Role to remove")
async def remove_xp_role(ctx: discord.ApplicationContext, role: discord.Role):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    remove_role_xp_rule(ctx.guild.id, role.id)
    logger.info(f"➖ Removed role '{role.name}' ({role.id}) from XP rule list for guild {ctx.guild.name} ({ctx.guild.id})")
    await ctx.respond(f"✅ Role `{role.name}` removed from XP rule list.")


@bot.slash_command(name="clear_xp_roles", description="Clear all XP role rules (everyone earns XP)")
@is_admin_or_owner()
async def clear_xp_roles(ctx: discord.ApplicationContext):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    clear_role_xp_rules(ctx.guild.id)
    logger.info(f"🧹 Cleared all XP role rules in guild {ctx.guild.name} ({ctx.guild.id})")
    await ctx.respond("✅ All XP role rules cleared. Everyone can now earn XP.")


@bot.slash_command(name="exclude_champion_role", description="Prevent a role from being eligible for Champion")
@is_admin_or_owner()
@discord.option("role", discord.Role, description="Role to exclude")
async def exclude_champion_role(ctx: discord.ApplicationContext, role: discord.Role):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    add_champion_exclude_role(ctx.guild.id, role.id)
    await ctx.respond(f"🚫 `{role.name}` is now excluded from Champion eligibility.")


@bot.slash_command(name="include_champion_role", description="Re-include a role for Champion eligibility")
@is_admin_or_owner()
@discord.option("role", discord.Role, description="Role to include")
async def include_champion_role(ctx: discord.ApplicationContext, role: discord.Role):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    remove_champion_exclude_role(ctx.guild.id, role.id)
    await ctx.respond(f"✅ `{role.name}` is now eligible for Champion again.")


# @bot.slash_command(name="recalculate_levels", description="Recalculate all user levels based on current XP")
# @commands.is_owner()
# async def recalculate_levels(ctx: discord.ApplicationContext):
#     logger.info(f"🛠️ /recalculate_levels triggered by {ctx.author.id} ({ctx.author.display_name}) in {ctx.guild.id} ({ctx.guild.name})")
#
#     updated_count = 0
#
#     with sqlite3.connect(DB_PATH) as conn:
#         cursor = conn.cursor()
#         cursor.execute("SELECT user_id, guild_id, xp, level FROM xp")
#         rows = cursor.fetchall()
#
#         for user_id, guild_id, xp, old_level in rows:
#             new_level = calculate_level(xp)
#             if new_level != old_level:
#                 logger.info(f"🔁 User {user_id} in guild {guild_id}: Level {old_level} ➜ {new_level}")
#                 cursor.execute(
#                     "UPDATE xp SET level = ? WHERE user_id = ? AND guild_id = ?",
#                     (new_level, user_id, guild_id)
#                 )
#                 updated_count += 1
#
#         conn.commit()
#
#     await ctx.respond(f"✅ Recalculated levels for {updated_count} users.")


# @bot.slash_command(name="update_portal_ids", description="Update portal IDs for registered users")
# @commands.is_owner()
# async def update_portal_ids(ctx: discord.ApplicationContext):
#     logger.info(f"🔄 Portal ID update started by {ctx.author.display_name} ({ctx.author.id})")
#     await ctx.defer(ephemeral=True)
#
#     # Step 1: Fetch all users missing portal ID
#     with sqlite3.connect(DB_PATH) as conn:
#         cursor = conn.cursor()
#         cursor.execute("SELECT user_id, forum_username FROM users WHERE portal_id IS NULL")
#         users = cursor.fetchall()
#
#     if not users:
#         await ctx.respond("✅ All registered users already have portal IDs assigned.", ephemeral=True)
#         return
#
#     # Step 2: Fetch latest username ➝ uid map from API
#     try:
#         async with aiohttp.ClientSession() as session:
#             async with session.get("https://portal.sim-football.com/api/isfl/v1/bank/header-info") as resp:
#                 if resp.status != 200:
#                     await ctx.respond("⚠️ Could not fetch portal data. Try again later.", ephemeral=True)
#                     logger.warning(f"❌ Failed to fetch portal data (status code {resp.status})")
#                     return
#                 data = await resp.json()
#     except Exception as e:
#         logger.error(f"❌ Error fetching portal user list: {e}")
#         await ctx.respond("❌ Failed to contact the portal API.", ephemeral=True)
#         return
#
#     username_to_uid = {
#         entry["username"].lower(): entry["uid"]
#         for entry in data if "username" in entry and "uid" in entry
#     }
#
#     # Step 3: Update DB with portal IDs
#     updated = 0
#     skipped = 0
#
#     with sqlite3.connect(DB_PATH) as conn:
#         cursor = conn.cursor()
#         for user_id, username in users:
#             if not username:
#                 logger.warning(f"⚠️ Skipping user_id {user_id} with no forum_username")
#                 skipped += 1
#                 continue
#
#             uid = username_to_uid.get(username.lower())
#             if uid:
#                 cursor.execute(
#                     "UPDATE users SET portal_id = ? WHERE user_id = ?",
#                     (uid, user_id)
#                 )
#                 updated += 1
#                 logger.info(f"✅ Updated portal ID for '{username}' (user_id {user_id})")
#             else:
#                 logger.info(f"❌ No portal ID found for '{username}'")
#                 skipped += 1
#
#         conn.commit()
#
#     logger.info(f"🔚 Portal ID update complete. Updated: {updated}, Skipped: {skipped}")
#     await ctx.respond(f"🔄 Portal ID update complete.\n✅ Updated: {updated}\n⏭️ Skipped: {skipped}", ephemeral=True)


@bot.slash_command(name="set_champion_channel", description="Set the channel to announce the weekly champion")
@is_admin_or_owner()
@discord.option("channel", discord.TextChannel, description="Channel to announce the champion")
async def set_champion_channel_cmd(ctx: discord.ApplicationContext, channel: discord.TextChannel):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return
    set_champion_channel(ctx.guild.id, channel.id)
    logger.info(f"📢 Champion announcement channel set to '{channel.name}' ({channel.id}) for guild {ctx.guild.name} ({ctx.guild.id})")
    await ctx.respond(f"📢 Champion announcements will be sent to {channel.mention}.")


# @bot.slash_command(name="random_user", description="Select a random fully registered user")
# @commands.is_owner()
# async def random_user(ctx: discord.ApplicationContext):
#     logger.info(f"🎲 Random user selection initiated by {ctx.author} in guild {ctx.guild.name} ({ctx.guild.id})")
#     await ctx.defer()
#
#     users = get_all_registered_users()
#     if not users:
#         logger.info("❌ No registered users found")
#         await ctx.respond("No registered users found.")
#         return
#
#     selected_user = random.choice(users)
#     user_id, forum_username = selected_user
#     member = ctx.guild.get_member(user_id)
#     name = member.display_name if member else f"<@{user_id}>"
#
#     logger.info(f"🎯 Selected user: {name} ({user_id}) - {forum_username}")
#     await ctx.respond(f"🎉 Randomly selected user: **{name}** (Forum username: `{forum_username}`)")


@bot.slash_command(name="unregistered_wall", description="Show a list of unregistered users and their missed payouts")
async def unregistered_wall(ctx: discord.ApplicationContext):
    if ctx.guild is None:
        await ctx.respond("❌ This command must be used in a server.")
        return

    await ctx.defer()
    logger.info(f"📥 /unregistered_wall command invoked by {ctx.author} in guild {ctx.guild.name} ({ctx.guild.id})")

    unregistered = get_top_unregistered_users(ctx.guild.id)  # [(user_id, xp)]
    unregistered = [(uid, xp, last_prompt) for uid, xp, last_prompt in unregistered if xp > 0]
    if not unregistered:
        await ctx.respond("🎉 All users who have earned XP are registered!")
        return

    # Map: user_id -> last_prompt timestamp or "Never"
    with sqlite3.connect(DB_PATH) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT user_id, last_prompt FROM register_prompts")
        prompt_data = {row[0]: row[1] for row in cursor.fetchall()}

    per_page = 10
    total_pages = (len(unregistered) + per_page - 1) // per_page
    logger.info(f"📊 Unregistered wall: {len(unregistered)} entries, {total_pages} total pages")

    def format_embed(page: int):
        start = page * per_page
        end = start + per_page
        entries = unregistered[start:end]
        description = ""

        for i, (user_id, xp, last_prompt) in enumerate(entries, start=start + 1):
            member = ctx.guild.get_member(user_id)
            name = member.display_name if member else f"<@{user_id}>"
            level = calculate_level(xp)
            payout = level * 100_000
            last_prompt = prompt_data.get(user_id, "Never")
            if last_prompt != "Never":
                last_prompt = datetime.fromisoformat(last_prompt).strftime("%b %d %Y %H:%M")
            description += (
                f"**{i}.** {name} — `{xp} XP` | 💸 Missed: `${payout:,}` | 🕒 Last Prompted: `{last_prompt}`\n"
            )

        logger.info(f"📄 Rendered unregistered wall page {page + 1}/{total_pages}")
        return discord.Embed(
            title=f"🟥 Unregistered Wall of Shame (Page {page + 1}/{total_pages})",
            description=description or "No unregistered users on this page.",
            color=discord.Color.red()
        )

    class UnregisteredWallView(View):
        def __init__(self):
            super().__init__(timeout=600)
            self.page = 0
            self.prev_button = Button(label="⏮️ Prev", style=discord.ButtonStyle.secondary)
            self.next_button = Button(label="⏭️ Next", style=discord.ButtonStyle.secondary)
            self.prev_button.callback = self.prev_page
            self.next_button.callback = self.next_page
            self.add_item(self.prev_button)
            self.add_item(self.next_button)

        async def prev_page(self, interaction: discord.Interaction):
            if self.page > 0:
                self.page -= 1
                await interaction.response.edit_message(embed=format_embed(self.page), view=self)

        async def next_page(self, interaction: discord.Interaction):
            if self.page < total_pages - 1:
                self.page += 1
                await interaction.response.edit_message(embed=format_embed(self.page), view=self)

    if total_pages == 1:
        await ctx.respond(embed=format_embed(0))
    else:
        await ctx.respond(embed=format_embed(0), view=UnregisteredWallView())


@bot.slash_command(name="test_payout", description="Run a test payout without resetting XP")
@is_admin_or_owner()
async def test_payout(ctx: discord.ApplicationContext):
    await ctx.defer(ephemeral=True)
    logger.info(f"🧪 Test payout triggered by {ctx.author} in {ctx.guild.name}")
    await process_payouts(reset=False)
    await ctx.respond("🧪 Test payout executed (no reset).", ephemeral=True)


if __name__ == "__main__":
    logger.info("🚀 Starting bot...")
    bot.run(CONFIG["discord_token"])
