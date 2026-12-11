# Promachos mode

Promachos mode shows your conversations with the Promachos as a messenger. His
replies show as bubbles, one per paragraph, and yours on the right. While he works,
one status line under your message names what he is doing, then turns into
"Typing…" just before his reply. Tables sit on their own card. A gray line gives
the time after an hour's pause or when a new day starts, and marks a handoff or
a fork. Tasks starting and finishing and pull request checks stay out of the chat:
while anything runs, one line at the end reads "Working on N things" with each job's
latest update, and disappears when the work is done. A task or command that fails stays
as a red line where it failed until the Promachos reports the failure. On web and
desktop, point at one of his messages to see its time and a Reply button beside it.
Questions and approvals appear as cards in the chat. The conversation list shows
the start of each conversation's newest message, or what he is doing while he works
or needs you. A dot on the row shows its state: blue while he works, orange when he
waits for you or a usage limit, red when a run failed, and green for a reply you have
not opened yet.

## Start

1. Open **Settings → Promachos** and choose the project that is the Promachos home,
   or choose **New home** to create one. Each machine saves its own home, so every
   app connected to it uses the same home without setup.
2. On web or desktop, choose **Promachos** in the switch at the top of the sidebar.
3. Use the **+** button beside the search field to start a conversation.

Choose **Code** in the same switch to return to the standard view. Each view returns
to the thread you last had open in it, and the standard view's thread list stays where
you left it. A window remembers this until it is reloaded. The conversation's actions, such as rename, files and git, are in the
menu on its title. The round ghost button beside the title sets what the conversation
does while idle.

The search field above the list finds conversations of the home by title and by
message text, including snoozed and settled ones. A message you have typed but not
sent shows as a **Draft** row at the top of the list; open it to continue, or use its
**×** to discard it.

When you are connected to several machines, each one lists its own home. The
Promachos view shows the conversations of all of them. While the sidebar groups
projects by repository, every project that is the same repository as any machine's
home counts as part of the home, even on a machine that names another home or none.

## Settle and snooze

Swipe a conversation sideways with two fingers on the trackpad, as in Messages or
Mail: one way shows **Settle**, the other **Snooze**. Right-click a conversation for
the same actions and the rest of the standard view's thread menu. A settled or snoozed
conversation leaves the list for a collapsed **Snoozed** or **Settled** group at the
bottom. Open the group and swipe or right-click the conversation to wake or un-settle
it; a snoozed one also returns when its time comes.

In the standard view, the home's conversations sit in a collapsed **Promachos**
section of the thread list, so they do not mix with your other threads. Pinned,
snoozed and settled ones stay in those sections.

## On the phone

The mobile app has a **Promachos** tab first in the bottom bar. It lists the home's
conversations, and the button at the bottom starts one. Chats look and behave as on
desktop; files, git and terminal are in the round **…** menu. **Settings → Promachos**
on the phone changes the same machine setting as on desktop. Swipe a conversation
left to settle or snooze it, and swipe one in the **Snoozed** or **Settled** group to
bring it back.

Opening the app without a link or notification returns to the tab you used last. On
the Promachos tab that is the conversation you had open, or the list if you had left
it. The first time, the app opens on the Promachos tab.

## Create a home

**New home** asks for a folder, `~/promachos` unless you change it, and creates it on
the environment's own machine, so it works for remote environments too. The folder
becomes a git repository with a starter `AGENTS.md` and a `CLAUDE.md` that points to
it, is added as a project, and becomes that machine's home.

Write the Promachos persona under "Who I am" in that `AGENTS.md`. Every
conversation in the home reads it.

Files, a git repository or a project already there are kept as they are, so you can
point **New home** at an existing folder. If creation fails, Settings shows why;
fix the cause and choose **Create** again.

An agent can set a machine's home without the app: put the project's id under
`promachosHome` in that server's `settings.json`, the file that also holds its Prism
roles. Running apps pick up the change without a restart.

## Good to know

- Only conversations in the home show as chats. Other threads keep the standard view,
  and agents a conversation starts stay in its Lineage section.
- Type a custom answer to a question in the composer, as in the standard view.
- The Promachos can answer another thread's question or approval for you when no
  parent thread can: the thread has no parent, or its parent was deleted or has
  been idle for 30 minutes. A parent that is still active answers first.
  The answered request shows "Answered by the Promachos for you". This works only
  in conversations started in Promachos mode after this update, while the
  Promachos list has a model.
- A new conversation starts on the first model with capacity in the Promachos list
  under **Settings → Promachos**. If that list is empty, it starts on the model picked in
  the composer. If no listed model has capacity, the conversation does not start and
  the chat shows why.
- The right panel and the composer work as they do in the standard view.
