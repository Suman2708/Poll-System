import express from 'express';
import cors from 'cors';
import { createServer } from 'http';
import { Server } from 'socket.io';

const app = express();
app.use(cors());

const server = createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

// in-memory state
let currentPoll = null;
let pollResults = null;
let studentsAnswered = new Set();
let students = {}; // socketId -> { name }
let teacherSocketId = null;
let pollHistory = [];

// helpers
const allStudentsAnswered = () =>
  Object.keys(students).length > 0 &&
  studentsAnswered.size === Object.keys(students).length;

const broadcastStateToTeacher = () => {
  if (teacherSocketId) {
    io.to(teacherSocketId).emit('poll-state', {
      currentPoll,
      results: pollResults,
      canCreatePoll:
        !currentPoll || Date.now() > currentPoll.expiresAt || allStudentsAnswered()
    });
  }
};

const broadcastParticipants = () => {
  const list = Object.entries(students).map(([id, s]) => ({ id, name: s.name }));
  io.emit('students-list', list);
};

// socket connections
io.on('connection', socket => {
  // teacher join
  socket.on('join-as-teacher', () => {
    teacherSocketId = socket.id;
    socket.join('teachers');
    broadcastStateToTeacher();
  });

  // student join
  socket.on('join-as-student', name => {
    students[socket.id] = { name };
    socket.join('students');

    socket.emit('joined-successfully', { name });
    io.emit('student-count-updated', Object.keys(students).length);
    broadcastParticipants();

    // send active poll
    if (currentPoll && Date.now() < currentPoll.expiresAt) {
      io.to(socket.id).emit('new-question', currentPoll);
    }
    broadcastStateToTeacher();
  });

  // create poll
socket.on('create-poll', ({ question, options, correctIndex, duration }) => {
  if (socket.id !== teacherSocketId) return;

  if (currentPoll && !allStudentsAnswered()) return;

  // RESET OLD POLL HERE
  studentsAnswered = new Set();

  const timeLimit = duration || 60;
  const expiresAt = Date.now() + timeLimit * 1000;

  currentPoll = {
    id: Date.now(),
    question,
    options,
    correctIndex,
    expiresAt
  };

  pollResults = options.map(() => 0);

  io.emit('new-question', currentPoll);
  broadcastStateToTeacher();
});


  // submit answer
  socket.on('submit-answer', ({ pollId, optionIndex }) => {
  if (!currentPoll || pollId !== currentPoll.id) return;
  if (Date.now() > currentPoll.expiresAt) return;
  if (studentsAnswered.has(socket.id)) return;

  studentsAnswered.add(socket.id);
  if (pollResults[optionIndex] !== undefined) {
    pollResults[optionIndex] += 1;
  }

  const payload = { pollId, results: pollResults };
  io.emit('live-results-update', payload);

  if (allStudentsAnswered()) {
    const snapshot = {
      poll: currentPoll,
      results: pollResults
    };

    pollHistory.unshift(snapshot);
    io.emit('poll-ended', snapshot);

    // ❗ DO NOT reset here
    broadcastStateToTeacher();
  }
});


  // chat
  socket.on('chat-message', msg => {
    const from =
      socket.id === teacherSocketId
        ? 'Teacher'
        : students[socket.id]?.name || 'Student';

    io.emit('chat-message', { from, text: msg.text, senderId: socket.id });

    if (socket.id !== teacherSocketId && teacherSocketId) {
      io.to(teacherSocketId).emit('chat-notification');
    }
  });

  // kick student
  socket.on('kick-student', studentId => {
    if (socket.id !== teacherSocketId) return;
    if (!students[studentId]) return;

    io.to(studentId).emit('kicked-out');
    delete students[studentId];
    studentsAnswered.delete(studentId);
    broadcastParticipants();
  });

  // poll history (bonus)
  socket.on('get-poll-history', () => {
    if (socket.id !== teacherSocketId) return;
    io.to(socket.id).emit('poll-history', pollHistory.slice(0, 20));
  });

  socket.on('disconnect', () => {
    if (socket.id === teacherSocketId) teacherSocketId = null;
    if (students[socket.id]) {
      delete students[socket.id];
      studentsAnswered.delete(socket.id);
      broadcastParticipants();
    }
    broadcastStateToTeacher();
  });
});

app.get('/', (_req, res) => res.send('Live Poll Server Running'));

server.listen(4000, () => console.log('Server running on port 4000'));
